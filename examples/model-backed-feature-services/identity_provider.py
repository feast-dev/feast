"""A toy OpenID Connect provider, so the demo runs without Keycloak.

For demonstration only: anyone holding this object can issue tokens.
"""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa


class IdentityProvider:
    def __init__(self) -> None:
        self._key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(self._key.public_key()))
        jwk.update(kid="demo", use="sig", alg="RS256")
        documents = {}

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                document = documents.get(self.path)
                self.send_response(200 if document else 404)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(document or {}).encode())

            def log_message(self, *args: object) -> None:
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_port}"
        documents["/.well-known/openid-configuration"] = {
            "issuer": self.url,
            "authorization_endpoint": f"{self.url}/authorize",
            "token_endpoint": f"{self.url}/token",
            "jwks_uri": f"{self.url}/jwks",
        }
        documents["/jwks"] = {"keys": [jwk]}
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def token(self, username: str, *roles: str) -> str:
        now = int(time.time())
        claims = {
            "preferred_username": username,
            "roles": list(roles),
            "iss": self.url,
            "iat": now,
            "exp": now + 600,
        }
        return jwt.encode(claims, self._key, "RS256", headers={"kid": "demo"})

    def close(self) -> None:
        self._server.shutdown()
