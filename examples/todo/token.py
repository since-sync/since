"""Mint an HS256 token for local development.

    SINCE_JWT_SECRET=... python3 token.py red

Prints a token for the issuer in since.json, valid for one hour, whose
scope claim grants team_id:<team>. Production tokens come from your own
auth provider; this script only exists so you can try Since without one.
"""

import base64
import hashlib
import hmac
import json
import os
import sys
import time


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def main() -> None:
    team = sys.argv[1] if len(sys.argv) > 1 else "red"
    secret = os.environ["SINCE_JWT_SECRET"].encode()
    header = {"alg": "HS256", "typ": "JWT"}
    claims = {
        "iss": "https://auth.example.com",
        "sub": "dev-user",
        "exp": int(time.time()) + 3600,
        "scope": [f"team_id:{team}"],
    }
    signing_input = b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())
    signature = hmac.new(secret, signing_input.encode(), hashlib.sha256).digest()
    print(signing_input + "." + b64(signature))


if __name__ == "__main__":
    main()
