"""One-off OAuth helper: prints LINKEDIN_ACCESS_TOKEN and LINKEDIN_PERSON_URN.

Usage: python get_linkedin_token.py
Requires LINKEDIN_CLIENT_ID / LINKEDIN_CLIENT_SECRET / LINKEDIN_REDIRECT_URI in .env
and the products "Share on LinkedIn" + "Sign In with LinkedIn using OpenID Connect"
enabled on your LinkedIn app.
"""
import secrets
import sys
from urllib.parse import parse_qs, urlencode, urlparse

import httpx

from app.config import get_settings

AUTH_URL = "https://www.linkedin.com/oauth/v2/authorization"
TOKEN_URL = "https://www.linkedin.com/oauth/v2/accessToken"
USERINFO_URL = "https://api.linkedin.com/v2/userinfo"
SCOPES = "openid profile w_member_social"


def main() -> int:
    settings = get_settings()
    if not (settings.linkedin_client_id and settings.linkedin_client_secret):
        print("Set LINKEDIN_CLIENT_ID and LINKEDIN_CLIENT_SECRET in .env first.")
        return 1

    state = secrets.token_urlsafe(16)
    url = AUTH_URL + "?" + urlencode(
        {
            "response_type": "code",
            "client_id": settings.linkedin_client_id,
            "redirect_uri": settings.linkedin_redirect_uri,
            "state": state,
            "scope": SCOPES,
        }
    )
    print("\n1. Open this URL, log in and click Allow:\n\n" + url)
    print(
        "\n2. Your browser will redirect to the redirect URI and likely show an error"
        "\n   page (nothing is listening there). That's fine: copy the FULL address-bar URL."
    )
    redirected = input("\nPaste the full redirected URL: ").strip()

    params = parse_qs(urlparse(redirected).query)
    if params.get("state", [""])[0] != state:
        print("State mismatch; aborting (possible CSRF or a stale URL).")
        return 1
    code = params.get("code", [""])[0]
    if not code:
        print(f"No authorization code found. LinkedIn said: {params.get('error_description', params)}")
        return 1

    with httpx.Client(timeout=15) as client:
        token_response = client.post(
            TOKEN_URL,
            data={
                "grant_type": "authorization_code",
                "code": code,
                "client_id": settings.linkedin_client_id,
                "client_secret": settings.linkedin_client_secret,
                "redirect_uri": settings.linkedin_redirect_uri,
            },
        )
        if token_response.status_code != 200:
            print(f"Token exchange failed ({token_response.status_code}): {token_response.text}")
            return 1
        token = token_response.json()

        info = client.get(
            USERINFO_URL,
            headers={"Authorization": f"Bearer {token['access_token']}"},
        )
        if info.status_code != 200:
            print(f"Userinfo failed ({info.status_code}): {info.text}")
            return 1

    days = int(token.get("expires_in", 0)) // 86400
    print("\nAdd these to .env (token expires in about %d days):\n" % days)
    print(f"LINKEDIN_ACCESS_TOKEN={token['access_token']}")
    print(f"LINKEDIN_PERSON_URN=urn:li:person:{info.json()['sub']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())