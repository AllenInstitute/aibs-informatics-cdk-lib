"""Digest Pinning -- resolving a mutable container image tag to its content digest.

A Mirror is a CloudFormation custom resource, and CloudFormation invokes one only when its
properties change. Mirroring ``:latest`` to ``:latest`` would therefore copy the image once
at first deploy and then freeze the ECR copy forever while ``latest`` moved on upstream.
Resolving the tag to its immutable digest at synth time is what makes the mirror's
properties change whenever the upstream image does, so mirroring requires it.

The lookup is an anonymous manifest ``HEAD`` against the OCI Distribution API, issued with
stdlib ``urllib`` so that Digest Pinning costs no runtime dependency. A registry that answers
``401`` gets the standard bearer flow: a token from the realm its ``WWW-Authenticate``
challenge names, then one retry. The ``Accept`` header lists the index media types as well
as the single-manifest ones, so a multi-platform image resolves to its image index digest;
that is the correct thing to pin and to mirror, because the per-platform child is selected
at pull time.

Auth is pluggable via ``auth_header`` so a token can be supplied if the package ever goes
private, but no credential plumbing exists today -- see ADR 0002.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from http.client import HTTPMessage
from typing import IO

logger = logging.getLogger(__name__)

DEFAULT_TAG = "latest"
"""The tag an image reference means when it names none."""

DIGEST_HEADER = "Docker-Content-Digest"
"""The manifest response header carrying the content digest."""

MANIFEST_MEDIA_TYPES = (
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
)
"""Manifest media types to accept, multi-platform indexes first."""

DEFAULT_TIMEOUT: float = 10.0
"""Seconds to wait on each registry request before giving up."""

REGISTRY_API_HOSTS = {"docker.io": "registry-1.docker.io"}
"""Registries whose Distribution API is served from a different host than the image name's."""

AuthHeaderProvider = Callable[[str, str], str | None]
"""Builds the ``Authorization`` header value for a ``(registry, repository)`` pair.

Returning ``None`` sends the manifest request anonymously, answering any bearer challenge.
"""


class DigestResolutionError(RuntimeError):
    """Raised when a container image tag cannot be resolved to a content digest."""


_DEFAULT_PORTS = {"http": 80, "https": 443}


def _origin(url: str) -> tuple[str, str | None, int | None]:
    """Return the ``(scheme, host, port)`` origin of a URL, filling in the default port."""
    parts = urllib.parse.urlsplit(url)
    return parts.scheme, parts.hostname, parts.port or _DEFAULT_PORTS.get(parts.scheme)


class _RegistryRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Follow a registry's redirects without leaking its ``Authorization`` header.

    The header stays on a redirect to the same origin and is dropped on one to any other
    origin. A redirect from HTTPS to plain HTTP is refused, because the digest it would
    return is what a mirror pins.
    """

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: HTTPMessage,
        newurl: str,
    ) -> urllib.request.Request | None:
        if _origin(req.full_url)[0] == "https" and _origin(newurl)[0] != "https":
            raise urllib.error.HTTPError(
                req.full_url, code, f"refusing a redirect from HTTPS to {newurl}", headers, fp
            )
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is not None and _origin(newurl) != _origin(req.full_url):
            redirected.remove_header("Authorization")
        return redirected


_OPENER = urllib.request.build_opener(_RegistryRedirectHandler)
"""Opens every registry request, so each follows redirects by ``_RegistryRedirectHandler``."""


def parse_image_reference(image_uri: str) -> tuple[str, str | None, str | None]:
    """Split a container image URI into its name, tag, and digest.

    A colon only introduces a tag when it comes after the last ``/``; before that it is a
    registry port.

    Args:
        image_uri: An image reference such as ``ghcr.io/org/repo:v1`` or
            ``ghcr.io/org/repo@sha256:abc123``.

    Returns:
        A ``(name, tag, digest)`` tuple, where ``name`` includes the registry host and
        ``tag`` and ``digest`` are None when the reference does not carry them.
    """
    name, _, digest = image_uri.partition("@")
    head, separator, candidate_tag = name.rpartition(":")
    tag = None
    if separator and "/" not in candidate_tag:
        name, tag = head, candidate_tag
    return name, tag or None, digest or None


def digest_to_tag(digest: str) -> str:
    """Convert a content digest into a tag that ECR will accept.

    ``:`` is illegal in an image tag, so ``sha256:abc123`` becomes ``sha256-abc123``.

    Args:
        digest: A content digest, e.g. ``sha256:abc123``.

    Returns:
        The digest rendered as a legal tag.
    """
    return digest.replace(":", "-")


def resolve_image_digest(
    image_name: str,
    tag: str = DEFAULT_TAG,
    *,
    auth_header: AuthHeaderProvider | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> str:
    """Resolve a container image tag to the content digest it currently points at.

    Args:
        image_name: The image name including its registry host, e.g.
            ``ghcr.io/alleninstitute/aibs-informatics-aws-lambda``.
        tag: The tag to resolve. Defaults to ``latest``.
        auth_header: Builds the ``Authorization`` header for the manifest request. Defaults
            to an anonymous request, answering the registry's bearer challenge if it sends one.
        timeout: Seconds to wait on each registry request.

    Returns:
        The content digest, e.g. ``sha256:abc123``.

    Raises:
        DigestResolutionError: If the registry is unreachable, refuses the request, or
            answers without a digest header. Never falls back to the mutable tag.
    """
    registry, _, repository = image_name.partition("/")
    if not repository:
        raise _resolution_error(image_name, tag, "the reference names no registry host to ask")
    if registry == "docker.io" and "/" not in repository:
        repository = f"library/{repository}"  # Docker Hub's implicit official-image namespace

    url = f"https://{REGISTRY_API_HOSTS.get(registry, registry)}/v2/{repository}/manifests/{tag}"
    try:
        header = auth_header(registry, repository) if auth_header else None
        try:
            digest = _head_manifest(url, header, timeout)
        except urllib.error.HTTPError as e:
            if e.code != 401 or header:
                raise
            challenge = e.headers.get("WWW-Authenticate", "")
            header = _answer_challenge(challenge, registry, repository, timeout)
            digest = _head_manifest(url, header, timeout)
    except DigestResolutionError:
        raise
    except (OSError, ValueError) as e:
        raise _resolution_error(image_name, tag, f"{type(e).__name__}: {e}") from e

    if not digest:
        raise _resolution_error(
            image_name, tag, f"the registry answered without a {DIGEST_HEADER} header"
        )

    logger.debug("Resolved %s:%s to %s", image_name, tag, digest)
    return digest


def _head_manifest(url: str, header: str | None, timeout: float) -> str | None:
    """HEAD a manifest and return its digest header, if the registry sent one."""
    request = urllib.request.Request(
        url, method="HEAD", headers={"Accept": ", ".join(MANIFEST_MEDIA_TYPES)}
    )
    if header:
        request.add_header("Authorization", header)
    with _OPENER.open(request, timeout=timeout) as response:
        return response.headers.get(DIGEST_HEADER)


def _answer_challenge(challenge: str, registry: str, repository: str, timeout: float) -> str:
    """Answer a ``WWW-Authenticate: Bearer`` challenge with an anonymous token header."""
    scheme, _, params = challenge.partition(" ")
    fields = dict(re.findall(r'(\w+)="([^"]*)"', params))
    token = None
    if scheme.lower() == "bearer" and "realm" in fields:
        query = urllib.parse.urlencode({k: fields[k] for k in ("service", "scope") if k in fields})
        realm = fields["realm"]
        # A realm may carry its own query, such as ?tenant=public, which must be kept.
        separator = "&" if "?" in realm else "?"
        token_request = urllib.request.Request(f"{realm}{separator}{query}")
        with _OPENER.open(token_request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
        token = payload.get("token") or payload.get("access_token")
    if not token:
        raise DigestResolutionError(
            f"Registry '{registry}' issued no anonymous pull token for '{repository}'. "
            "The package is probably private; this library builds no credential plumbing, "
            "so pin the digest explicitly instead."
        )
    return f"Bearer {token}"


def _resolution_error(image_name: str, tag: str, reason: str) -> DigestResolutionError:
    """Build the hard error raised when a tag cannot be resolved.

    Args:
        image_name: The image name that failed to resolve.
        tag: The tag that failed to resolve.
        reason: What went wrong, phrased to follow a colon.

    Returns:
        The error to raise, naming the fix.
    """
    return DigestResolutionError(
        f"Could not resolve '{image_name}:{tag}' to a content digest: {reason}. "
        "A mirror must be digest-pinned -- CloudFormation would otherwise copy the tag "
        "once and never notice it moving -- so this cannot silently fall back to the "
        f"mutable tag. Pin the digest explicitly ('{image_name}@sha256:<hex>') to skip "
        "this lookup and keep synth offline-capable, or give synth network access to "
        f"'{image_name.partition('/')[0]}'."
    )
