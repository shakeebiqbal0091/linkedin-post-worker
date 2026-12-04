import re
from typing import Any

import httpx

from app.config import get_settings

_RESERVED_CHARS = re.compile(r"[\\|{}@\[\]()<>#*_~]")
_ESCAPED_HASHTAG = re.compile(r"\\#(\w+)")


def to_little_text(text: str) -> str:
    """Escape LinkedIn 'little text' markup; keep #tags as real hashtags."""
    escaped = _RESERVED_CHARS.sub(lambda m: "\\" + m.group(0), text)
    return _ESCAPED_HASHTAG.sub(
        lambda m: "{hashtag|\\#|" + m.group(1) + "}", escaped
    )


class LinkedInServiceError(Exception):
    """Base exception for LinkedIn publishing failures."""


class LinkedInConfigurationError(LinkedInServiceError):
    """Raised when required LinkedIn settings are missing or invalid."""


class LinkedInAuthenticationError(LinkedInServiceError):
    """Raised when LinkedIn rejects the access token or permissions."""


class LinkedInRateLimitError(LinkedInServiceError):
    """Raised when LinkedIn rate-limits a publishing request."""


class LinkedInTimeoutError(LinkedInServiceError):
    """Raised when a request to LinkedIn times out."""


class LinkedInNetworkError(LinkedInServiceError):
    """Raised when a request cannot reach LinkedIn."""


class LinkedInAPIError(LinkedInServiceError):
    """Raised when LinkedIn returns an unsuccessful or incomplete response."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class LinkedInService:
    """Publish text-only posts to a member's LinkedIn profile."""

    API_URL = "https://api.linkedin.com/rest/posts"
    DEFAULT_API_VERSION = "202611"
    REQUEST_TIMEOUT_SECONDS = 10.0

    def __init__(self, api_version: str = DEFAULT_API_VERSION) -> None:
        if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", api_version):
            raise LinkedInConfigurationError(
                "LinkedIn API version must use the YYYYMM format."
            )

        settings = get_settings()
        access_token = settings.linkedin_access_token.strip()
        person_urn = settings.linkedin_person_urn.strip()

        if not access_token:
            raise LinkedInConfigurationError(
                "LinkedIn access token is not configured."
            )
        person_prefix = "urn:li:person:"
        if (
            not person_urn.startswith(person_prefix)
            or not person_urn[len(person_prefix) :]
        ):
            raise LinkedInConfigurationError(
                "A personal LinkedIn profile URN is not configured."
            )

        self._access_token = access_token
        self._person_urn = person_urn
        self._api_version = api_version

    async def publish_post(self, content: str) -> str:
        """Publish non-empty text and return its LinkedIn post ID."""
        if not content or not content.strip():
            raise ValueError("Post content cannot be empty.")

        headers = {
            "Authorization": f"Bearer {self._access_token}",
            "LinkedIn-Version": self._api_version,
            "X-Restli-Protocol-Version": "2.0.0",
            "Content-Type": "application/json",
        }
        payload: dict[str, Any] = {
            "author": self._person_urn,
            "commentary": to_little_text(content.strip()),
            "visibility": "PUBLIC",
            "distribution": {
                "feedDistribution": "MAIN_FEED",
                "targetEntities": [],
                "thirdPartyDistributionChannels": [],
            },
            "lifecycleState": "PUBLISHED",
            "isReshareDisabledByAuthor": False,
        }

        try:
            async with httpx.AsyncClient(
                timeout=self.REQUEST_TIMEOUT_SECONDS
            ) as client:
                response = await client.post(
                    self.API_URL,
                    headers=headers,
                    json=payload,
                )
        except httpx.TimeoutException:
            raise LinkedInTimeoutError(
                "The LinkedIn request timed out."
            ) from None
        except httpx.RequestError:
            raise LinkedInNetworkError(
                "The LinkedIn request failed due to a network error."
            ) from None

        if response.status_code in (401, 403):
            raise LinkedInAuthenticationError(
                "LinkedIn rejected the access token or required permissions."
            )
        if response.status_code == 429:
            raise LinkedInRateLimitError(
                "LinkedIn rate-limited the publishing request."
            )
        if response.status_code != httpx.codes.CREATED:
            raise LinkedInAPIError(
                "LinkedIn returned an unsuccessful response.",
                status_code=response.status_code,
            )

        post_id = response.headers.get("x-restli-id")
        if not post_id or not post_id.strip():
            raise LinkedInAPIError(
                "LinkedIn did not return a post ID.",
                status_code=response.status_code,
            )

        return post_id.strip()
