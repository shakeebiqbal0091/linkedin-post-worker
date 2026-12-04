import json
from collections.abc import Callable
from types import SimpleNamespace

import httpx
import pytest

import app.services.linkedin_service as linkedin_service


_REAL_ASYNC_CLIENT = httpx.AsyncClient
TEST_ACCESS_TOKEN = "test-access-token"
TEST_PERSON_URN = "urn:li:person:test-member"


@pytest.fixture
def install_mock_linkedin(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[..., linkedin_service.LinkedInService]:
    def install(
        handler: Callable[[httpx.Request], httpx.Response],
        *,
        access_token: str = TEST_ACCESS_TOKEN,
        person_urn: str = TEST_PERSON_URN,
    ) -> linkedin_service.LinkedInService:
        settings = SimpleNamespace(
            linkedin_access_token=access_token,
            linkedin_person_urn=person_urn,
        )
        transport = httpx.MockTransport(handler)

        monkeypatch.setattr(
            linkedin_service,
            "get_settings",
            lambda: settings,
        )
        monkeypatch.setattr(
            linkedin_service.httpx,
            "AsyncClient",
            lambda **kwargs: _REAL_ASYNC_CLIENT(
                transport=transport,
                **kwargs,
            ),
        )

        return linkedin_service.LinkedInService()

    return install


@pytest.mark.asyncio
async def test_publish_post_sends_text_post_and_returns_post_id(
    install_mock_linkedin: Callable[..., linkedin_service.LinkedInService],
) -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            201,
            headers={"x-restli-id": "urn:li:share:test-post"},
        )

    service = install_mock_linkedin(respond)

    post_id = await service.publish_post("  Hello LinkedIn  ")

    assert post_id == "urn:li:share:test-post"
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert str(request.url) == "https://api.linkedin.com/rest/posts"
    assert request.headers["Authorization"] == f"Bearer {TEST_ACCESS_TOKEN}"
    assert request.headers["LinkedIn-Version"] == "202611"
    assert request.headers["X-Restli-Protocol-Version"] == "2.0.0"
    assert request.headers["Content-Type"] == "application/json"
    assert json.loads(request.read()) == {
        "author": TEST_PERSON_URN,
        "commentary": "Hello LinkedIn",
        "visibility": "PUBLIC",
        "distribution": {
            "feedDistribution": "MAIN_FEED",
            "targetEntities": [],
            "thirdPartyDistributionChannels": [],
        },
        "lifecycleState": "PUBLISHED",
        "isReshareDisabledByAuthor": False,
    }


@pytest.mark.parametrize("content", ["", "  \t\n"])
@pytest.mark.asyncio
async def test_publish_post_rejects_empty_content(
    content: str,
    install_mock_linkedin: Callable[..., linkedin_service.LinkedInService],
) -> None:
    service = install_mock_linkedin(
        lambda _request: pytest.fail("Empty content must not send a request.")
    )

    with pytest.raises(ValueError, match="content cannot be empty"):
        await service.publish_post(content)


@pytest.mark.parametrize(
    ("access_token", "person_urn", "message"),
    [
        ("", TEST_PERSON_URN, "access token"),
        ("   ", TEST_PERSON_URN, "access token"),
        (TEST_ACCESS_TOKEN, "urn:li:organization:test", "profile URN"),
        (TEST_ACCESS_TOKEN, "urn:li:person:", "profile URN"),
    ],
)
def test_service_rejects_missing_credentials_or_invalid_person_urn(
    access_token: str,
    person_urn: str,
    message: str,
    install_mock_linkedin: Callable[..., linkedin_service.LinkedInService],
) -> None:
    with pytest.raises(linkedin_service.LinkedInConfigurationError, match=message):
        install_mock_linkedin(
            lambda _request: pytest.fail(
                "Invalid settings must not send a request."
            ),
            access_token=access_token,
            person_urn=person_urn,
        )


@pytest.mark.parametrize(
    ("status_code", "error_type"),
    [
        (401, linkedin_service.LinkedInAuthenticationError),
        (403, linkedin_service.LinkedInAuthenticationError),
        (429, linkedin_service.LinkedInRateLimitError),
        (500, linkedin_service.LinkedInAPIError),
    ],
)
@pytest.mark.asyncio
async def test_publish_post_maps_unsuccessful_http_statuses(
    status_code: int,
    error_type: type[linkedin_service.LinkedInServiceError],
    install_mock_linkedin: Callable[..., linkedin_service.LinkedInService],
) -> None:
    service = install_mock_linkedin(lambda _request: httpx.Response(status_code))

    with pytest.raises(error_type) as exc_info:
        await service.publish_post("A test post")

    if isinstance(exc_info.value, linkedin_service.LinkedInAPIError):
        assert exc_info.value.status_code == status_code
    assert TEST_ACCESS_TOKEN not in str(exc_info.value)


@pytest.mark.parametrize(
    ("failure", "error_type"),
    [
        (
            httpx.ReadTimeout("mock timeout"),
            linkedin_service.LinkedInTimeoutError,
        ),
        (
            httpx.ConnectError("mock network failure"),
            linkedin_service.LinkedInNetworkError,
        ),
    ],
)
@pytest.mark.asyncio
async def test_publish_post_maps_timeout_and_network_errors(
    failure: httpx.RequestError,
    error_type: type[linkedin_service.LinkedInServiceError],
    install_mock_linkedin: Callable[..., linkedin_service.LinkedInService],
) -> None:
    def fail_request(request: httpx.Request) -> httpx.Response:
        raise type(failure)(str(failure), request=request)

    service = install_mock_linkedin(fail_request)

    with pytest.raises(error_type):
        await service.publish_post("A test post")


@pytest.mark.asyncio
async def test_publish_post_rejects_success_without_post_id(
    install_mock_linkedin: Callable[..., linkedin_service.LinkedInService],
) -> None:
    service = install_mock_linkedin(lambda _request: httpx.Response(201))

    with pytest.raises(
        linkedin_service.LinkedInAPIError,
        match="did not return a post ID",
    ):
        await service.publish_post("A test post")


def test_to_little_text_escapes_reserved_characters_and_keeps_hashtags() -> None:
    assert linkedin_service.to_little_text("MCP (Model Context Protocol)") == (
        "MCP \\(Model Context Protocol\\)"
    )
    assert linkedin_service.to_little_text("Hi #AI #MCP") == (
        "Hi {hashtag|\\#|AI} {hashtag|\\#|MCP}"
    )