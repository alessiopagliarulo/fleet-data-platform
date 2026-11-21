"""X-API-Key authentication (constant-time compare)."""

import hmac

from fastapi import HTTPException, Request, Security
from fastapi.security import APIKeyHeader

_header = APIKeyHeader(name="X-API-Key", auto_error=False, description="Shared API key")


def require_key(request: Request, key: str | None = Security(_header)) -> None:
    expected = request.app.state.settings.api_key
    if not key or not hmac.compare_digest(key.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="missing or invalid X-API-Key")
