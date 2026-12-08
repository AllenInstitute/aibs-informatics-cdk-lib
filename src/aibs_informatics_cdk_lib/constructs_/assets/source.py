"""Package source models for resolving code and container image assets.

This module provides Pydantic models for referencing specific versions of a package,
whether from a Git repository or a container image registry.
"""

import re
from typing import Annotated, Literal

from pydantic import BaseModel, Discriminator

from aibs_informatics_cdk_lib.common.git import SHA_PATTERN, GitUrl, is_local_repo, is_repo_url

# Matches container image references: registry.tld[:port]/path[:tag][@sha256:digest]
_CONTAINER_IMAGE_RE = re.compile(
    r"^(?P<image>[\w.\-]+\.[\w.\-]+(?::\d+)?(?:/[\w.\-]+)+)"
    r"(?::(?P<tag>[\w][\w.\-]*))?(?:@(?P<digest>sha256:[a-fA-F0-9]+))?$"
)


class PackageSource(BaseModel):
    """Base reference to a specific version of a package."""

    source_type: str

    def version_id(self) -> str:
        """The deterministic identifier for the exact version this source names.

        Returns:
            An identifier that is stable for a given version of the source.

        Raises:
            NotImplementedError: Always; subclasses must implement this.
        """
        raise NotImplementedError

    @classmethod
    def from_str(cls, value: str) -> "PackageSource":
        """Parse a string into the appropriate source type.

        Handles:
          - Git SSH/HTTPS URLs:  git@github.com:org/repo.git
          - Git URLs with ref:   git@github.com:org/repo.git#v1.2.3
          - Local repo paths:    /home/user/workspace/my-repo
          - Container images:    ghcr.io/org/repo:tag
          - Container digests:   ghcr.io/org/repo@sha256:abc123

        A git ref lands on the GitSource field matching its kind. Refs the URL does not
        classify (e.g. ``#v1.2.3``) land on ``branch``, which resolves to a tag of that name
        when no such branch exists; see ``GitUrl``. A qualified branch
        (``#refs/heads/main``) lands on ``branch`` with its namespace kept, so that it never
        resolves to a tag.

        Args:
            value: The string to parse.

        Returns:
            A GitSource or ContainerImageSource instance.

        Raises:
            ValueError: If the string cannot be parsed as any known source type.
        """
        if is_repo_url(value):
            git_url = GitUrl(value)
            ref, ref_kind = git_url.ref, git_url.ref_kind
            if ref_kind == "branch":
                ref = f"refs/heads/{ref}"
            return GitSource(
                url=git_url.repo_base_url,
                branch=ref if ref_kind in ("branch", "branch_or_tag") else None,
                tag=ref if ref_kind == "tag" else None,
                commit=ref if ref_kind == "commit" else None,
            )

        if is_local_repo(value):
            return GitSource(url=value)

        match = _CONTAINER_IMAGE_RE.match(value)
        if match:
            return ContainerImageSource(
                image=match.group("image"),
                tag=match.group("tag") or "latest",
                digest=match.group("digest"),
            )

        raise ValueError(
            f"Cannot parse '{value}' as a package source. "
            "Expected a git URL, local repo path, or container image reference."
        )


class GitSource(PackageSource):
    """Reference to a git repository, optionally pinned to a specific ref.

    ``branch`` is a bare name, which resolves to a tag of that name when no such branch exists,
    or ``refs/heads/<name>``, which resolves to the branch only.
    """

    source_type: Literal["git"] = "git"
    url: str
    branch: str | None = None
    commit: str | None = None
    tag: str | None = None

    def version_id(self) -> str:
        """The ref this source pins, most specific first.

        Returns:
            The commit, tag, or branch -- or ``"HEAD"`` when no ref is pinned.
        """
        return self.commit or self.tag or self.branch or "HEAD"

    @property
    def repo_url_with_ref(self) -> str:
        """Reconstruct the URL with ref appended (e.g. repo.git#v1.2.3).

        Compatible with the existing clone_repo / resolve_repo_path functions
        which parse the #ref fragment.
        """
        if self.commit:
            ref = self.commit
        elif self.tag:
            # Qualify a tag, or it would be reparsed as a branch and resolve to a same-named one.
            ref = f"refs/tags/{self.tag}"
        elif self.branch and re.fullmatch(SHA_PATTERN, self.branch):
            # Qualify a SHA-like branch name, or it would be reparsed as a commit. The cost is
            # that it no longer falls back to a same-named tag.
            ref = f"refs/heads/{self.branch}"
        else:
            ref = self.branch
        if ref:
            return f"{self.url}#{ref}"
        return self.url


class ContainerImageSource(PackageSource):
    """Reference to a pre-built container image in a registry."""

    source_type: Literal["container"] = "container"
    image: str
    tag: str = "latest"
    digest: str | None = None

    def version_id(self) -> str:
        """The most specific identifier this source pins.

        Returns:
            The digest if one is pinned, otherwise the tag.
        """
        return self.digest or self.tag

    @property
    def image_uri(self) -> str:
        """Full image URI suitable for ECR/Batch/ECS consumption."""
        if self.digest:
            return f"{self.image}@{self.digest}"
        return f"{self.image}:{self.tag}"


PackageSourceType = Annotated[
    GitSource | ContainerImageSource,
    Discriminator("source_type"),
]
"""Discriminated union type for use in other Pydantic models."""
