"""A Docker Asset -- one container image and its per-service representations.

Each AWS service consumes a container image differently: Batch wants a URI string, ECS
wants an ``ecs.ContainerImage``, Lambda wants a ``lambda_.DockerImageCode``. Those
representations belong to a single image, not to the Assets Construct that collects
several of them, so they hang off ``DockerAsset``.

``DockerAsset`` is a ``constructs.Construct`` rather than a plain value object so that it
can own child constructs -- the ``DockerImageAsset`` it builds, the existing ECR
repository it references, or the ECR repository and deployments used to mirror a
Container Image Source in-region.
"""

import logging
import re
from collections.abc import Sequence
from typing import Any

import aws_cdk as cdk
import constructs
from aibs_informatics_core.env import EnvBase
from aws_cdk import aws_ecr as ecr
from aws_cdk import aws_ecr_assets as ecr_assets
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_lambda as lambda_

from aibs_informatics_cdk_lib.constructs_.assets.registry import (
    DEFAULT_TAG,
    digest_to_tag,
    parse_image_reference,
    resolve_image_digest,
)
from aibs_informatics_cdk_lib.constructs_.assets.source import (
    ContainerImageSource,
    PackageSource,
)
from aibs_informatics_cdk_lib.project.utils import get_env_base

logger = logging.getLogger(__name__)

IMAGE_CONSTRUCT_ID = "Image"
"""Construct id of the ``DockerImageAsset`` a locally built ``DockerAsset`` owns."""

MIRROR_REPOSITORY_CONSTRUCT_ID = "MirrorRepository"
"""Construct id of the ECR repository a ``DockerAsset`` creates to mirror into."""

MIRROR_CONSTRUCT_ID_PREFIX = "Mirror"
"""Construct id prefix of the ``ECRDeployment`` copying an image to one destination tag."""

# Matches an image in a private ECR repository: <account>.dkr.ecr.<region>.amazonaws.com/...
_ECR_IMAGE_URI_RE = re.compile(
    r"^(?P<account>\d{12})\.dkr\.ecr\.(?P<region>[a-z0-9-]+)\.amazonaws\.com/"
    r"(?P<repository>[^:@]+)(?::(?P<tag>[^@]+))?(?:@(?P<digest>sha256:[a-fA-F0-9]+))?$"
)


class DockerAsset(constructs.Construct):
    """A single container image, built locally or resolved from a registry.

    Use the factories rather than the constructor: ``from_source`` when you have a
    Source, ``from_local_build`` when you have a docker build context, and
    ``from_registry`` when you have a pre-built image reference.
    """

    def __init__(
        self,
        scope: constructs.Construct,
        id: str,
        *,
        directory: str | None = None,
        registry_image_uri: str | None = None,
        source: PackageSource | None = None,
        mirror_to_ecr: bool = False,
        ecr_repository: ecr.IRepository | None = None,
        mirror_tags: Sequence[str] | None = None,
        pin_digest: bool = False,
        **image_asset_props: Any,
    ) -> None:
        """Create a Docker Asset from exactly one of a build context or a registry URI.

        Args:
            scope: The parent construct.
            id: The construct id.
            directory: The docker build context to build the image from. Mutually
                exclusive with ``registry_image_uri``.
            registry_image_uri: The URI of a pre-built image in a registry. Mutually
                exclusive with ``directory``.
            source: The Source this image was produced from, recorded for provenance.
            mirror_to_ecr: Copy the registry image into an ECR repository at deploy time so
                workloads pull in-region. Requires the ``ecr-mirror`` extra, and resolves
                the source tag to its digest at synth -- see ``pin_digest``. Consumers do
                not wait for the copy, so give each one ``consumer.node.add_dependency(asset)``.
                The digest tag names a source index but holds its linux/amd64 image, because
                Lambda only runs single-architecture images.
            ecr_repository: The repository to mirror into. Defaults to one this construct
                creates, named ``{env_base}-{asset_name}`` and retained on stack deletion.
                Only valid alongside ``mirror_to_ecr``.
            mirror_tags: Moving aliases to publish beside the immutable ``sha256-<hex>``
                tag, one ``ECRDeployment`` each. The digest tag is always published, and it
                is what ``ecr_image_uri``, Lambda, and ECS reference. Defaults to the source
                tag; ``[]`` publishes the digest tag alone. Only valid alongside
                ``mirror_to_ecr``.
            pin_digest: Resolve the source tag to its immutable digest and reference the
                image by that digest, for direct pull as well as mirroring. Off by default
                so that direct pull keeps following the mutable tag. Mirroring pins
                regardless, because a mirror of a mutable tag would freeze on first deploy.
            **image_asset_props: Additional props forwarded to
                ``aws_ecr_assets.DockerImageAsset`` (e.g. ``file``, ``platform``,
                ``build_ssh``, ``asset_name``, ``extra_hash``, ``exclude``). Only valid
                alongside ``directory``.

        Raises:
            ValueError: If neither or both of ``directory`` and ``registry_image_uri`` are
                given, if image asset props or registry-only options are given for the
                wrong one of the two, or if a mirror option is given without
                ``mirror_to_ecr``.
            ImportError: If ``mirror_to_ecr`` is set without the ``ecr-mirror`` extra.
            DigestResolutionError: If the source tag has to be resolved to a digest and the
                registry cannot be reached.
        """
        super().__init__(scope, id)

        if (directory is None) == (registry_image_uri is None):
            raise ValueError(
                "DockerAsset requires exactly one of `directory` (build the image) or "
                "`registry_image_uri` (use a pre-built image)."
            )
        if directory is None and image_asset_props:
            raise ValueError(
                f"Docker image asset props {sorted(image_asset_props)} are only valid when "
                "building from a `directory`."
            )
        if directory is not None and (
            mirror_to_ecr or pin_digest or ecr_repository is not None or mirror_tags is not None
        ):
            raise ValueError(
                "Mirroring and digest pinning apply to a `registry_image_uri`. An image "
                "built from a `directory` is already published to the CDK asset repository "
                "in ECR, and its digest is only known after the build."
            )
        if not mirror_to_ecr and (ecr_repository is not None or mirror_tags is not None):
            raise ValueError(
                "`ecr_repository` and `mirror_tags` configure a mirror, so they do nothing "
                "unless `mirror_to_ecr=True` is also passed."
            )

        self._source = source
        self._registry_image_uri = registry_image_uri
        self._image_asset = (
            ecr_assets.DockerImageAsset(
                self, IMAGE_CONSTRUCT_ID, directory=directory, **image_asset_props
            )
            if directory is not None
            else None
        )
        self._mirror_repository: ecr.IRepository | None = None
        self._mirror_tags: tuple[str, ...] = ()
        self._ecr_repository: ecr.IRepository | None = None
        self._ecr_tag_or_digest: str | None = None
        self._ecr_region: str | None = None

        if registry_image_uri is not None and (mirror_to_ecr or pin_digest):
            image_name, tag, digest = parse_image_reference(registry_image_uri)
            # An explicitly pinned digest is already the answer, so skip the network and
            # keep synth offline-capable.
            digest = digest or resolve_image_digest(image_name, tag or DEFAULT_TAG)
            if pin_digest:
                self._registry_image_uri = f"{image_name}@{digest}"
            if mirror_to_ecr:
                self._mirror(
                    image_name=image_name,
                    tag=tag,
                    digest=digest,
                    ecr_repository=ecr_repository,
                    mirror_tags=mirror_tags,
                )
        # A mirror wins over an ECR origin: copying into another region or account is why
        # an image already in ECR would be mirrored.
        if self._mirror_repository is not None:
            self._ecr_repository = self._mirror_repository
            self._ecr_tag_or_digest = self._mirror_tags[0]
            # The mirror copies into its repository's region, which a supplied one may set.
            # An imported repository's env.region is the importing stack's, whatever its
            # ARN says, so read the region from the ARN when it is known at synth. An ARN
            # can be partly a token, such as one from Stack.format_arn(), whose partition is
            # always a token, so check the region field rather than the whole ARN.
            arn_region = cdk.Arn.split(
                self._mirror_repository.repository_arn, cdk.ArnFormat.SLASH_RESOURCE_NAME
            ).region
            self._ecr_region = (
                self._mirror_repository.env.region
                if arn_region is None or cdk.Token.is_unresolved(arn_region)
                else arn_region
            )
        elif ecr_image := _ECR_IMAGE_URI_RE.match(self._registry_image_uri or ""):
            self._ecr_repository = ecr.Repository.from_repository_attributes(
                self,
                "Repository",
                repository_arn=cdk.Stack.of(self).format_arn(
                    service="ecr",
                    account=ecr_image["account"],
                    region=ecr_image["region"],
                    resource="repository",
                    resource_name=ecr_image["repository"],
                ),
                repository_name=ecr_image["repository"],
            )
            self._ecr_tag_or_digest = ecr_image["digest"] or ecr_image["tag"]
            self._ecr_region = ecr_image["region"]

    # -----------------------------------------------------------------------------
    # Factories
    # -----------------------------------------------------------------------------

    @classmethod
    def from_source(
        cls,
        scope: constructs.Construct,
        id: str,
        source: PackageSource,
        *,
        directory: str | None = None,
        mirror_to_ecr: bool = False,
        ecr_repository: ecr.IRepository | None = None,
        mirror_tags: Sequence[str] | None = None,
        pin_digest: bool = False,
        **image_asset_props: Any,
    ) -> "DockerAsset":
        """Create a Docker Asset from a Source, building or resolving as the Source requires.

        A Container Image Source names an image that already exists, so it is used
        directly. A Git Source has to be built, which needs a checkout -- pass the
        directory it was checked out into.

        Args:
            scope: The parent construct.
            id: The construct id.
            source: The Source to produce the image from.
            directory: The docker build context. Required for a Git Source, ignored for
                a Container Image Source.
            mirror_to_ecr: Mirror the image into ECR. Only valid for a Container Image
                Source; see ``DockerAsset.__init__``.
            ecr_repository: The repository to mirror into. Only valid for a Container Image
                Source; see ``DockerAsset.__init__``.
            mirror_tags: The aliases the mirror publishes. Only valid for a Container
                Image Source; see ``DockerAsset.__init__``.
            pin_digest: Reference the image by its resolved digest. Only valid for a
                Container Image Source; see ``DockerAsset.__init__``.
            **image_asset_props: Additional props forwarded to
                ``aws_ecr_assets.DockerImageAsset``.

        Returns:
            A Docker Asset for the given Source.

        Raises:
            ValueError: If the Source must be built but no ``directory`` was given, or if a
                registry-only option was given for a Source that has to be built.
        """
        if isinstance(source, ContainerImageSource):
            return cls.from_registry(
                scope,
                id,
                source,
                mirror_to_ecr=mirror_to_ecr,
                ecr_repository=ecr_repository,
                mirror_tags=mirror_tags,
                pin_digest=pin_digest,
            )
        if mirror_to_ecr or pin_digest or ecr_repository is not None or mirror_tags is not None:
            raise ValueError(
                f"Mirroring and digest pinning are not available for {type(source).__name__}: "
                "an image built from a checkout is already published to the CDK asset "
                "repository in ECR."
            )
        if directory is None:
            raise ValueError(
                f"Cannot build a Docker Asset from {type(source).__name__} without a "
                "`directory` to build from. Resolve the Source to a checkout first."
            )
        return cls.from_local_build(
            scope, id, directory=directory, source=source, **image_asset_props
        )

    @classmethod
    def from_local_build(
        cls,
        scope: constructs.Construct,
        id: str,
        *,
        directory: str,
        source: PackageSource | None = None,
        **image_asset_props: Any,
    ) -> "DockerAsset":
        """Create a Docker Asset by building an image from a local docker build context.

        Args:
            scope: The parent construct.
            id: The construct id.
            directory: The docker build context.
            source: The Source the build context came from, recorded for provenance.
            **image_asset_props: Additional props forwarded to
                ``aws_ecr_assets.DockerImageAsset`` (e.g. ``file``, ``platform``,
                ``build_ssh``, ``asset_name``, ``extra_hash``, ``exclude``).

        Returns:
            A Docker Asset wrapping the built image.
        """
        return cls(scope, id, directory=directory, source=source, **image_asset_props)

    @classmethod
    def from_registry(
        cls,
        scope: constructs.Construct,
        id: str,
        image: ContainerImageSource | str,
        *,
        mirror_to_ecr: bool = False,
        ecr_repository: ecr.IRepository | None = None,
        mirror_tags: Sequence[str] | None = None,
        pin_digest: bool = False,
    ) -> "DockerAsset":
        """Create a Docker Asset from an image that is already published to a registry.

        Args:
            scope: The parent construct.
            id: The construct id.
            image: A Container Image Source, or an image URI string.
            mirror_to_ecr: Mirror the image into ECR; see ``DockerAsset.__init__``.
            ecr_repository: The repository to mirror into; see ``DockerAsset.__init__``.
            mirror_tags: The aliases the mirror publishes; see ``DockerAsset.__init__``.
            pin_digest: Reference the image by its resolved digest; see
                ``DockerAsset.__init__``.

        Returns:
            A Docker Asset referencing the published image.
        """
        source: ContainerImageSource | None = None
        registry_image_uri: str
        if isinstance(image, ContainerImageSource):
            source, registry_image_uri = image, image.image_uri
        else:
            registry_image_uri = image
        return cls(
            scope,
            id,
            registry_image_uri=registry_image_uri,
            source=source,
            mirror_to_ecr=mirror_to_ecr,
            ecr_repository=ecr_repository,
            mirror_tags=mirror_tags,
            pin_digest=pin_digest,
        )

    # -----------------------------------------------------------------------------
    # Mirroring
    # -----------------------------------------------------------------------------

    def _mirror(
        self,
        *,
        image_name: str,
        tag: str | None,
        digest: str,
        ecr_repository: ecr.IRepository | None,
        mirror_tags: Sequence[str] | None,
    ) -> None:
        """Wire up the ECR repository and deployments that copy this image in-region.

        Args:
            image_name: The source image name, including its registry host.
            tag: The source tag, if the reference carried one.
            digest: The resolved content digest of the image to copy.
            ecr_repository: The repository to mirror into, or None to create one.
            mirror_tags: The aliases to publish beside the digest tag, or None for the
                source tag.

        Raises:
            ImportError: If the ``ecr-mirror`` extra is not installed.
        """
        docker_image_name, ecr_deployment = _import_ecr_deployment()

        if mirror_tags is None:
            mirror_tags = [tag] if tag else []
        # Consumers reference the digest tag, never an alias: an alias keeps its name when
        # the digest moves, so CloudFormation would see no change and keep the old image.
        tags = tuple(dict.fromkeys([digest_to_tag(digest), *mirror_tags]))

        repository = ecr_repository or self._create_mirror_repository(image_name)
        # Copy from the digest, never the tag: the custom resource reruns only when its
        # properties change, and a tag's properties do not change when the tag moves.
        source_uri = f"{image_name}@{digest}"
        for mirror_tag in tags:
            # Verbatim: sanitizing would collide `v1.2` with `v12`, and no tag can contain "/".
            ecr_deployment(
                self,
                f"{MIRROR_CONSTRUCT_ID_PREFIX}{mirror_tag}",
                src=docker_image_name(source_uri),
                dest=docker_image_name(repository.repository_uri_for_tag(mirror_tag)),
                image_arch=["amd64"],
            )

        self._mirror_repository = repository
        self._mirror_tags = tags

    def _create_mirror_repository(self, image_name: str) -> ecr.IRepository:
        """Create the ECR repository this image is mirrored into.

        Args:
            image_name: The source image name, whose last path segment names the asset.

        Returns:
            A repository named ``{env_base}-{asset_name}``, retained on stack deletion so
            that tearing down a stack never deletes images other stacks may still pull.
        """
        asset_name = image_name.rsplit("/", 1)[-1]
        return ecr.Repository(
            self,
            MIRROR_REPOSITORY_CONSTRUCT_ID,
            repository_name=f"{self._resolve_env_base()}-{asset_name}".lower(),
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

    def _resolve_env_base(self) -> EnvBase:
        """Find the environment this asset is being deployed into.

        Returns:
            The nearest ``EnvBase`` in scope, falling back to CDK context or environment.

        Raises:
            ValueError: If no environment can be resolved, since the default repository
                name is built from it.
        """
        for scope in reversed(self.node.scopes):
            env_base = getattr(scope, "env_base", None)
            if isinstance(env_base, EnvBase):
                return env_base
        try:
            return get_env_base(self.node)
        except Exception as e:
            raise ValueError(
                f"Cannot name an ECR repository to mirror '{self.node.path}' into: no "
                "EnvBase is in scope. Place this asset under an EnvBaseStack or "
                "EnvBaseConstruct, set the env base in CDK context, or pass "
                "`ecr_repository` to mirror into a repository you name yourself."
            ) from e

    # -----------------------------------------------------------------------------
    # Accessors
    # -----------------------------------------------------------------------------

    @property
    def source(self) -> PackageSource | None:
        """The Source this image was produced from, if one was recorded."""
        return self._source

    @property
    def docker_image_asset(self) -> ecr_assets.DockerImageAsset | None:
        """The underlying CDK asset for a locally built image, or None for a registry image."""
        return self._image_asset

    @property
    def mirror_repository(self) -> ecr.IRepository | None:
        """The ECR repository this image is mirrored into, or None if it is not mirrored."""
        return self._mirror_repository

    @property
    def mirror_tags(self) -> tuple[str, ...]:
        """The destination tags the mirror publishes, the digest tag first, or empty."""
        return self._mirror_tags

    @property
    def image_uri(self) -> str:
        """The most-local URI available for this image.

        Prefers a URI in an ECR repository we control over the image's origin registry,
        so that workloads pull in-region wherever that is possible.

        Returns:
            An image URI suitable for Batch, ECS, or anything else that takes a string.
        """
        return self.ecr_image_uri or self.source_image_uri

    @property
    def source_image_uri(self) -> str:
        """The URI of this image where its Source puts it.

        For a Container Image Source that is the origin registry, digest-pinned when
        ``pin_digest`` asked for it. For a locally built image there is no upstream
        registry, so it is the URI CDK publishes the built asset to.

        Returns:
            The image URI at its origin.
        """
        if self._image_asset is not None:
            return self._image_asset.image_uri
        # The constructor guarantees one of the two is set.
        return str(self._registry_image_uri)

    @property
    def ecr_image_uri(self) -> str | None:
        """The URI of this image inside an ECR repository, or None if it is not in one.

        A locally built image is published to the CDK asset repository, which is ECR. A
        mirrored image is in the mirror repository under its immutable digest tag, even
        when its origin is ECR too. Otherwise an image whose origin is an ECR repository is
        already in one, and any other registry image stays at its origin.

        Returns:
            The in-ECR image URI, or None when the image is only at its origin registry.
        """
        if self._image_asset is not None:
            return self._image_asset.image_uri
        if self._mirror_repository is not None:
            return self._mirror_repository.repository_uri_for_tag(self._mirror_tags[0])
        if self._ecr_repository is not None:
            return self._registry_image_uri
        return None

    def as_ecs_image(self) -> ecs.ContainerImage:
        """Present this image to ECS.

        ECS can pull directly from a public registry, so a Container Image Source needs
        no mirroring to be usable here. An image in ECR, mirrored or at its origin, goes
        through its repository so that the task execution role is granted pull access.

        Returns:
            The image as an ``ecs.ContainerImage``.
        """
        if self._image_asset is not None:
            return ecs.ContainerImage.from_docker_image_asset(self._image_asset)
        if self._ecr_repository is not None:
            return ecs.ContainerImage.from_ecr_repository(
                self._ecr_repository, tag=self._ecr_tag_or_digest
            )
        return ecs.ContainerImage.from_registry(self.image_uri)

    def as_lambda_code(self, scope: constructs.Construct) -> lambda_.DockerImageCode:
        """Present this image to Lambda.

        Lambda pulls only from ECR in the function's own region, so an image already in ECR
        is checked against the region of the stack that holds the function. That stack is
        found from ``scope``, which may differ from this asset's stack.

        Args:
            scope: Any construct in the stack of the function that uses this code, such as
                the function's own scope.

        Returns:
            The image as a ``lambda_.DockerImageCode``.

        Raises:
            ValueError: If the image is only available at a non-ECR registry. Lambda
                container images must live in ECR -- ``DockerImageCode`` offers only
                ``from_ecr()`` and ``from_image_asset()`` -- so the image has to be
                mirrored first. Provisioning that ECR repository here would create
                infrastructure as a side effect of reading a property, so it has to be
                asked for explicitly. Also raised for an image in ECR in a region other
                than the function's, when the function's region is known.
        """
        if self._ecr_repository is not None:
            region = cdk.Stack.of(scope).region
            if not cdk.Token.is_unresolved(region) and region != self._ecr_region:
                raise ValueError(
                    f"Cannot use '{self.source_image_uri}' as Lambda code for a function in "
                    f"{region}: it is in ECR in {self._ecr_region}, and Lambda pulls images "
                    "only from its own region. Pass `mirror_to_ecr=True` to a DockerAsset in "
                    f"a {region} stack to copy the image into ECR there."
                )
            return lambda_.DockerImageCode.from_ecr(
                self._ecr_repository, tag_or_digest=self._ecr_tag_or_digest
            )
        if self._image_asset is None:
            raise ValueError(
                f"Cannot use '{self.source_image_uri}' as Lambda code: Lambda container "
                "images must live in ECR, and this image is only available at its origin "
                "registry. Pass `mirror_to_ecr=True` for this asset to copy it into ECR."
            )
        return lambda_.DockerImageCode.from_ecr(
            self._image_asset.repository, tag_or_digest=self._image_asset.image_tag
        )


def _import_ecr_deployment() -> tuple[Any, Any]:
    """Import the optional ``cdk-ecr-deployment`` package, lazily.

    Mirroring is opt-in per Docker Asset, so its dependency is opt-in too: the extra requires
    ``cdk-ecr-deployment`` v4, the line it is tested against (3.x registers its custom
    resource under a different type), while ``gcs``, ``ocs``, and ``ocs-deploy`` pin
    ``~=3.1.13``, so a hard dependency would make those repos unresolvable.

    Returns:
        The ``DockerImageName`` and ``ECRDeployment`` classes.

    Raises:
        ImportError: If ``cdk-ecr-deployment`` is not installed, naming the extra.
    """
    try:
        from cdk_ecr_deployment import DockerImageName, ECRDeployment
    except ImportError as e:
        raise ImportError(
            "Mirroring a Docker Asset into ECR needs `cdk-ecr-deployment`, which is an "
            "optional dependency of aibs-informatics-cdk-lib. Install it with the "
            "`ecr-mirror` extra (e.g. `pip install 'aibs-informatics-cdk-lib[ecr-mirror]'` "
            "or `uv add 'aibs-informatics-cdk-lib[ecr-mirror]'`), or drop `mirror_to_ecr` "
            "and pull the image directly from its origin registry."
        ) from e
    return DockerImageName, ECRDeployment


DockerAssetLike = ecr_assets.DockerImageAsset | DockerAsset | str
"""Anything that can stand in for a container image reference.

Downstream Assets Constructs expose raw ``DockerImageAsset`` members alongside our
``DockerAsset`` ones, and callers sometimes have nothing but a URI string, so everything
that consumes an image accepts all three.
"""


def resolve_image_uri(asset: DockerAssetLike) -> str:
    """Resolve anything image-like to a container image URI.

    Args:
        asset: A ``DockerAsset``, a raw CDK ``DockerImageAsset``, or an image URI string.

    Returns:
        The container image URI.
    """
    return asset if isinstance(asset, str) else asset.image_uri
