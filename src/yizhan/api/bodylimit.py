"""Reject request bodies over MAX_PAYLOAD_BYTES (contracts section 1).

Content-Length can be missing or wrong, so the bytes actually received are counted.
The limit is small, so the body is buffered and then handed to the application.
"""

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from yizhan.api.errors import error_response

DEFAULT_LIMIT = 262144


class BodyLimitMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        settings = getattr(scope["app"].state, "settings", None)
        limit = settings.max_payload_bytes if settings else DEFAULT_LIMIT

        body = bytearray()
        while True:
            message = await receive()
            if message["type"] != "http.request":  # the client went away
                return
            body.extend(message.get("body", b""))
            if len(body) > limit:
                response = error_response(
                    413, "payload_too_large", f"Request body exceeds {limit} bytes"
                )
                await response(scope, receive, send)
                return
            if not message.get("more_body", False):
                break

        buffered: Message | None = {"type": "http.request", "body": bytes(body), "more_body": False}

        async def replay() -> Message:
            nonlocal buffered
            if buffered is not None:
                message, buffered = buffered, None
                return message
            return await receive()

        await self.app(scope, replay, send)
