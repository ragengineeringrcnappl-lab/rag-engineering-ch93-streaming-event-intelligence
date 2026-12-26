"""Bearer-token helpers shared by the control and data services. Tokens are HMAC-signed (see
app/security/tokens.py); the principal's status is re-read from the database on every call so a
revocation takes effect immediately, not when the token expires."""

from __future__ import annotations

from fastapi import HTTPException

from app.security.tokens import TokenError, verify_token
from app.streaming import store


def bearer(authorization: str | None) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="missing bearer token")
    return authorization[len("Bearer "):]


def principal_from_token(conn, token: str, signing_key: str) -> dict:
    try:
        claims = verify_token(token, signing_key)
    except TokenError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    principal = store.load_principal(conn, claims.get("sub", ""))
    if principal is None or principal["status"] != "active":
        raise HTTPException(status_code=401, detail="principal is unknown or revoked")
    return principal


def require_operator(conn, token: str, signing_key: str) -> dict:
    principal = principal_from_token(conn, token, signing_key)
    if principal["kind"] != "operator":
        raise HTTPException(status_code=403, detail="operator principal required")
    return principal
