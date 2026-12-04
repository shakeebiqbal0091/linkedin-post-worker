import sys
from datetime import datetime, timezone

import httpx

from app.config import get_settings


def main() -> int:
    s = get_settings()
    with httpx.Client(timeout=15) as client:
        intro = client.post(
            "https://www.linkedin.com/oauth/v2/introspectToken",
            data={
                "client_id": s.linkedin_client_id,
                "client_secret": s.linkedin_client_secret,
                "token": s.linkedin_access_token,
            },
        )
        print("Introspection HTTP status:", intro.status_code)
        if intro.status_code == 200:
            data = intro.json()
            print("active:", data.get("active"))
            print("scope:", data.get("scope"))
            exp = data.get("expires_at")
            if exp:
                print("expires:", datetime.fromtimestamp(int(exp), timezone.utc).isoformat())
            print("w_member_social granted:", "w_member_social" in (data.get("scope") or ""))
        else:
            print("Introspection body:", intro.text[:300])

        me = client.get(
            "https://api.linkedin.com/v2/userinfo",
            headers={"Authorization": f"Bearer {s.linkedin_access_token}"},
        )
        print("Userinfo HTTP status:", me.status_code)
        if me.status_code == 200:
            expected = f"urn:li:person:{me.json().get('sub')}"
            print("Token owner matches LINKEDIN_PERSON_URN:", expected == s.linkedin_person_urn.strip())
        else:
            print("Userinfo body:", me.text[:300])
    return 0


if __name__ == "__main__":
    sys.exit(main())