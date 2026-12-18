"""Request size limit, enforced while the body streams in.

Checking Content-Length alone is not enough: chunked requests do not send it.
"""

from fastapi import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.config import get_settings


class BodySizeLimitMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        s = get_settings()
        # Uploads are spooled to disk, other bodies are held in memory.
        limit = s.max_upload_bytes if scope["path"] == "/bulk-actions/csv" else s.max_json_bytes
        received = 0

        async def limited_receive() -> Message:
            nonlocal received
            message = await receive()
            received += len(message.get("body", b""))
            if received > limit:
                # Raised inside the route's body parsing, so FastAPI answers 413.
                raise HTTPException(status_code=413, detail=f"request body exceeds {limit} bytes")
            return message

        await self.app(scope, limited_receive, send)
