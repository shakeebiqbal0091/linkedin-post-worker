
import os
from dotenv import load_dotenv

load_dotenv()

required_vars = [
    "LINKEDIN_CLIENT_ID",
    "LINKEDIN_CLIENT_SECRET",
    "LINKEDIN_REDIRECT_URI",
    "LINKEDIN_ACCESS_TOKEN",
    "LINKEDIN_PERSON_URN",
]

print("\n=== LinkedIn Configuration Check ===")

for key in required_vars:
    value = os.getenv(key)
    status = "OK" if value else "MISSING"
    print(f"{key}: {status}")

person_urn = os.getenv("LINKEDIN_PERSON_URN")

if person_urn and person_urn.startswith("urn:li:person:"):
    print("\nPerson URN format: VALID")
else:
    print("\nPerson URN format: INVALID")
