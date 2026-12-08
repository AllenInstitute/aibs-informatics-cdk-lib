"""Tests for synth-time Digest Pinning.

Every test mocks the registry opener, except the redirect tests, which run urllib against
local HTTP servers on the loopback interface. Nothing here reaches a real registry -- the
point of pinning is that a mirror stays correct, not that a registry answers.
"""

import http.client
import http.server
import json
import threading
import urllib.error
import urllib.request
from collections.abc import Callable
from unittest.mock import patch

import pytest
from pytest import mark, param

from aibs_informatics_cdk_lib.constructs_.assets.registry import (
    _OPENER,
    DIGEST_HEADER,
    MANIFEST_MEDIA_TYPES,
    DigestResolutionError,
    digest_to_tag,
    parse_image_reference,
    resolve_image_digest,
)

IMAGE_NAME = "ghcr.io/alleninstitute/aibs-informatics-aws-lambda"
DIGEST = "sha256:" + "ab" * 32
CHALLENGE = (
    'Bearer realm="https://ghcr.io/token",service="ghcr.io",'
    'scope="repository:alleninstitute/aibs-informatics-aws-lambda:pull"'
)
TOKEN_URL = (
    "https://ghcr.io/token?service=ghcr.io"
    "&scope=repository%3Aalleninstitute%2Faibs-informatics-aws-lambda%3Apull"
)
MANIFEST_URL = "https://ghcr.io/v2/alleninstitute/aibs-informatics-aws-lambda/manifests/latest"


class FakeResponse:
    """The subset of an ``http.client.HTTPResponse`` the resolver uses."""

    def __init__(self, body: bytes = b"", headers: dict[str, str] | None = None):
        self._body = body
        self.headers = headers or {}

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "FakeResponse":
        return self

    def __exit__(self, *exc_info: object) -> bool:
        return False


def registry_responses(
    token_payload: dict | None = None,
    manifest_headers: dict[str, str] | None = None,
    challenge: str | None = CHALLENGE,
):
    """Build an ``_OPENER.open`` side effect answering the token and manifest requests.

    Args:
        token_payload: The JSON body the token endpoint returns.
        manifest_headers: The headers the manifest endpoint returns.
        challenge: The ``WWW-Authenticate`` header of the ``401`` an anonymous manifest
            request gets, or None to serve the manifest anonymously.

    Returns:
        A callable suitable as an ``_OPENER.open`` mock side effect, and the list it records
        every request into.
    """
    requests: list[urllib.request.Request] = []

    def urlopen(request: urllib.request.Request, **kwargs: object) -> FakeResponse:
        requests.append(request)
        if "/token" in request.full_url:
            payload = token_payload if token_payload is not None else {"token": "t0ken"}
            return FakeResponse(body=json.dumps(payload).encode("utf-8"))
        if challenge and not request.get_header("Authorization"):
            raise urllib.error.HTTPError(
                request.full_url,
                401,
                "Unauthorized",
                {"WWW-Authenticate": challenge},  # type: ignore[arg-type]
                None,
            )
        headers = manifest_headers if manifest_headers is not None else {DIGEST_HEADER: DIGEST}
        return FakeResponse(headers=headers)

    return urlopen, requests


# ---------------------------------------------------------------------------
# parse_image_reference
# ---------------------------------------------------------------------------


class TestParseImageReference:
    @mark.parametrize(
        "image_uri, expected",
        [
            param("ghcr.io/org/repo:v1.2.3", ("ghcr.io/org/repo", "v1.2.3", None), id="tag"),
            param("ghcr.io/org/repo", ("ghcr.io/org/repo", None, None), id="no-tag"),
            param(
                f"ghcr.io/org/repo@{DIGEST}",
                ("ghcr.io/org/repo", None, DIGEST),
                id="digest",
            ),
            param(
                f"ghcr.io/org/repo:v1@{DIGEST}",
                ("ghcr.io/org/repo", "v1", DIGEST),
                id="tag-and-digest",
            ),
            param(
                "registry.local:5000/org/repo:v1",
                ("registry.local:5000/org/repo", "v1", None),
                id="registry-port-and-tag",
            ),
            param(
                "registry.local:5000/org/repo",
                ("registry.local:5000/org/repo", None, None),
                id="registry-port-is-not-a-tag",
            ),
        ],
    )
    def test__parse_image_reference__splits_name_tag_and_digest(self, image_uri, expected):
        assert parse_image_reference(image_uri) == expected


# ---------------------------------------------------------------------------
# digest_to_tag
# ---------------------------------------------------------------------------


class TestDigestToTag:
    def test__digest_to_tag__replaces_the_illegal_colon(self):
        """`:` is illegal in an ECR tag, so the digest tag has to be sanitized."""
        assert digest_to_tag(DIGEST) == "sha256-" + "ab" * 32

    def test__digest_to_tag__leaves_a_sanitized_digest_alone(self):
        assert digest_to_tag("sha256-abc") == "sha256-abc"


# ---------------------------------------------------------------------------
# resolve_image_digest
# ---------------------------------------------------------------------------


class TestResolveImageDigest:
    def test__resolve_image_digest__returns_the_digest_header(self):
        urlopen, _ = registry_responses()
        with patch.object(_OPENER, "open", side_effect=urlopen):
            assert resolve_image_digest(IMAGE_NAME, "latest") == DIGEST

    def test__resolve_image_digest__answers_the_bearer_challenge_and_retries_once(self):
        urlopen, requests = registry_responses()
        with patch.object(_OPENER, "open", side_effect=urlopen):
            resolve_image_digest(IMAGE_NAME, "latest")
        assert [r.full_url for r in requests] == [MANIFEST_URL, TOKEN_URL, MANIFEST_URL]
        assert requests[0].get_header("Authorization") is None
        assert requests[2].get_method() == "HEAD"
        assert requests[2].get_header("Authorization") == "Bearer t0ken"

    def test__resolve_image_digest__anonymous_manifest_needs_no_token(self):
        urlopen, requests = registry_responses(challenge=None)
        with patch.object(_OPENER, "open", side_effect=urlopen):
            assert resolve_image_digest(IMAGE_NAME, "latest") == DIGEST
        assert [r.full_url for r in requests] == [MANIFEST_URL]

    @mark.parametrize("image_name", ["docker.io/library/python", "docker.io/python"])
    def test__resolve_image_digest__docker_hub_uses_its_api_host_and_challenge_realm(
        self, image_name
    ):
        challenge = (
            'Bearer realm="https://auth.docker.io/token",service="registry.docker.io",'
            'scope="repository:library/python:pull"'
        )
        urlopen, requests = registry_responses(challenge=challenge)
        with patch.object(_OPENER, "open", side_effect=urlopen):
            resolve_image_digest(image_name, "3.11")
        manifest_url = "https://registry-1.docker.io/v2/library/python/manifests/3.11"
        assert [r.full_url for r in requests] == [
            manifest_url,
            "https://auth.docker.io/token?service=registry.docker.io"
            "&scope=repository%3Alibrary%2Fpython%3Apull",
            manifest_url,
        ]

    def test__resolve_image_digest__keeps_the_query_a_challenge_realm_already_has(self):
        challenge = (
            'Bearer realm="https://auth.example/token?tenant=public",service="ghcr.io",'
            'scope="repository:alleninstitute/aibs-informatics-aws-lambda:pull"'
        )
        urlopen, requests = registry_responses(challenge=challenge)
        with patch.object(_OPENER, "open", side_effect=urlopen):
            assert resolve_image_digest(IMAGE_NAME, "latest") == DIGEST
        assert requests[1].full_url == (
            "https://auth.example/token?tenant=public&service=ghcr.io"
            "&scope=repository%3Aalleninstitute%2Faibs-informatics-aws-lambda%3Apull"
        )

    def test__resolve_image_digest__accepts_indexes_and_single_platform_manifests(self):
        """An index pins a multi-platform image; GHCR 404s an OCI manifest not accepted."""
        urlopen, requests = registry_responses()
        with patch.object(_OPENER, "open", side_effect=urlopen):
            resolve_image_digest(IMAGE_NAME, "latest")
        accept = requests[-1].get_header("Accept")
        assert accept is not None
        for media_type in MANIFEST_MEDIA_TYPES:
            assert media_type in accept
        assert "application/vnd.oci.image.manifest.v1+json" in accept

    def test__resolve_image_digest__defaults_to_the_latest_tag(self):
        urlopen, requests = registry_responses()
        with patch.object(_OPENER, "open", side_effect=urlopen):
            resolve_image_digest(IMAGE_NAME)
        assert requests[-1].full_url.endswith("/manifests/latest")

    def test__resolve_image_digest__accepts_an_access_token_field(self):
        urlopen, _ = registry_responses(token_payload={"access_token": "other"})
        with patch.object(_OPENER, "open", side_effect=urlopen):
            assert resolve_image_digest(IMAGE_NAME, "latest") == DIGEST

    def test__resolve_image_digest__uses_a_supplied_auth_header(self):
        """Auth is pluggable for a future private package; no token request is made."""
        urlopen, requests = registry_responses()
        with patch.object(_OPENER, "open", side_effect=urlopen):
            resolve_image_digest(IMAGE_NAME, "latest", auth_header=lambda reg, repo: "Bearer mine")
        assert len(requests) == 1
        assert requests[0].get_header("Authorization") == "Bearer mine"

    def test__resolve_image_digest__auth_header_provider_sees_registry_and_repository(self):
        urlopen, _ = registry_responses()
        seen: list[tuple[str, str]] = []
        with patch.object(_OPENER, "open", side_effect=urlopen):
            resolve_image_digest(
                IMAGE_NAME,
                "latest",
                auth_header=lambda reg, repo: seen.append((reg, repo)) or None,  # type: ignore
            )
        assert seen == [("ghcr.io", "alleninstitute/aibs-informatics-aws-lambda")]

    def test__resolve_image_digest__omits_authorization_when_the_provider_returns_none(self):
        urlopen, requests = registry_responses()
        with patch.object(_OPENER, "open", side_effect=urlopen):
            resolve_image_digest(IMAGE_NAME, "latest", auth_header=lambda reg, repo: None)
        assert requests[0].get_header("Authorization") is None


class TestResolveImageDigestFailures:
    """Resolution failure is a hard error naming the fix, never a fallback to the tag."""

    def test__resolve_image_digest__unreachable_registry_raises(self):
        with patch.object(_OPENER, "open", side_effect=urllib.error.URLError("no dns")):
            with pytest.raises(DigestResolutionError, match="Could not resolve"):
                resolve_image_digest(IMAGE_NAME, "latest")

    def test__resolve_image_digest__failure_names_the_explicit_digest_fix(self):
        with patch.object(_OPENER, "open", side_effect=urllib.error.URLError("no dns")):
            with pytest.raises(DigestResolutionError, match=r"@sha256:<hex>"):
                resolve_image_digest(IMAGE_NAME, "latest")

    def test__resolve_image_digest__http_error_raises(self):
        error = urllib.error.HTTPError(MANIFEST_URL, 404, "Not Found", {}, None)  # type: ignore
        with patch.object(_OPENER, "open", side_effect=error):
            with pytest.raises(DigestResolutionError, match="HTTPError"):
                resolve_image_digest(IMAGE_NAME, "latest")

    def test__resolve_image_digest__unparseable_token_response_raises(self):
        registry, _ = registry_responses()

        def urlopen(request, **kwargs):
            if "/token" in request.full_url:
                return FakeResponse(body=b"<html>not json</html>")
            return registry(request, **kwargs)

        with patch.object(_OPENER, "open", side_effect=urlopen):
            with pytest.raises(DigestResolutionError, match="Could not resolve"):
                resolve_image_digest(IMAGE_NAME, "latest")

    def test__resolve_image_digest__token_denied_raises_naming_private_packages(self):
        urlopen, _ = registry_responses(token_payload={"errors": ["denied"]})
        with patch.object(_OPENER, "open", side_effect=urlopen):
            with pytest.raises(DigestResolutionError, match="no anonymous pull token"):
                resolve_image_digest(IMAGE_NAME, "latest")

    def test__resolve_image_digest__missing_digest_header_raises(self):
        urlopen, _ = registry_responses(manifest_headers={})
        with patch.object(_OPENER, "open", side_effect=urlopen):
            with pytest.raises(DigestResolutionError, match=DIGEST_HEADER):
                resolve_image_digest(IMAGE_NAME, "latest")

    def test__resolve_image_digest__image_without_a_registry_host_raises(self):
        with patch.object(_OPENER, "open") as mock_urlopen:
            with pytest.raises(DigestResolutionError, match="no registry host"):
                resolve_image_digest("repo", "latest")
        mock_urlopen.assert_not_called()


class TLSlessHTTPSConnection(http.client.HTTPConnection):
    """Speaks plain HTTP for an ``https://`` URL, so a test can serve one without a cert."""

    def __init__(self, *args, context=None, **kwargs):
        super().__init__(*args, **kwargs)


class TestResolveImageDigestRedirects:
    """urllib's own redirect handling, exercised against real local HTTP servers.

    ``http.client.HTTPSConnection`` is swapped for a plain connection, so the ``https://``
    URLs the resolver builds reach these servers; nothing else about urllib is replaced.
    """

    @pytest.fixture(autouse=True)
    def tlsless_https(self):
        with patch.object(http.client, "HTTPSConnection", TLSlessHTTPSConnection):
            yield

    @staticmethod
    def serve(
        received: list[tuple[int, str, str | None]],
        redirect: Callable[[str], str | None] = lambda path: None,
    ) -> http.server.HTTPServer:
        """Serve manifest HEADs, recording each and redirecting paths ``redirect`` maps."""

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_HEAD(self):
                port = self.server.server_address[1]
                received.append((port, self.path, self.headers.get("Authorization")))
                if location := redirect(self.path):
                    self.send_response(307)
                    self.send_header("Location", location)
                else:
                    self.send_response(200)
                    self.send_header(DIGEST_HEADER, DIGEST)
                self.end_headers()

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server

    @staticmethod
    def resolve(origin: http.server.HTTPServer, repository: str) -> str:
        return resolve_image_digest(
            f"127.0.0.1:{origin.server_port}/{repository}",
            "v1",
            auth_header=lambda registry, repository: "Bearer s3cret",
            timeout=5,
        )

    def test__resolve_image_digest__keeps_authorization_on_a_same_origin_redirect(self):
        received: list[tuple[int, str, str | None]] = []
        origin = self.serve(
            received, lambda path: path.replace("/old/", "/new/") if "/old/" in path else None
        )
        try:
            assert self.resolve(origin, "org/old/repo") == DIGEST
        finally:
            origin.shutdown()
        port = origin.server_port
        assert received == [
            (port, "/v2/org/old/repo/manifests/v1", "Bearer s3cret"),
            (port, "/v2/org/new/repo/manifests/v1", "Bearer s3cret"),
        ]

    def test__resolve_image_digest__drops_authorization_on_a_cross_origin_redirect(self):
        received: list[tuple[int, str, str | None]] = []
        target = self.serve(received)
        origin = self.serve(received, lambda path: f"https://127.0.0.1:{target.server_port}{path}")
        try:
            assert self.resolve(origin, "org/repo") == DIGEST
        finally:
            origin.shutdown()
            target.shutdown()
        assert received == [
            (origin.server_port, "/v2/org/repo/manifests/v1", "Bearer s3cret"),
            (target.server_port, "/v2/org/repo/manifests/v1", None),
        ]

    def test__resolve_image_digest__refuses_a_redirect_from_https_to_http(self):
        received: list[tuple[int, str, str | None]] = []
        target = self.serve(received)
        origin = self.serve(received, lambda path: f"http://127.0.0.1:{target.server_port}{path}")
        try:
            with pytest.raises(DigestResolutionError, match="refusing a redirect from HTTPS"):
                self.resolve(origin, "org/repo")
        finally:
            origin.shutdown()
            target.shutdown()
        assert received == [(origin.server_port, "/v2/org/repo/manifests/v1", "Bearer s3cret")]
