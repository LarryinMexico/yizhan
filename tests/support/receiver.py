"""A fake webhook receiver: records what arrives and misbehaves on request.

Used in-process by the tests and as the `mock-receiver` service in compose.

    POST /hook/{name}       the webhook target
    POST /_control/{name}   {"mode": "ok|status|timeout|slow|close", "status": 500,
                             "delay": 1.0, "body": "...", "times": 3}
    GET  /_received/{name}  what arrived, oldest first
"""

import asyncio
import time
from typing import Any

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Route

DEFAULT_DELAY = {"slow": 1.0, "timeout": 30.0}


class CloseWithoutResponse(Response):
    """Promise a body, never send it, and let the server drop the connection."""

    async def __call__(self, scope, receive, send) -> None:
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-length", b"100")],
            }
        )


class Receiver:
    def __init__(self) -> None:
        self.behaviour: dict[str, dict[str, Any]] = {}
        self.requests: dict[str, list[dict[str, Any]]] = {}

    def control(self, name: str, mode: str = "ok", **options: Any) -> None:
        self.behaviour[name] = {"mode": mode, **options}

    def received(self, name: str) -> list[dict[str, Any]]:
        return self.requests.get(name, [])

    def _next_behaviour(self, name: str) -> dict[str, Any]:
        behaviour = self.behaviour.get(name, {"mode": "ok"})
        if "times" in behaviour:  # misbehave this many times, then recover
            if behaviour["times"] <= 0:
                return {"mode": "ok"}
            behaviour["times"] -= 1
        return behaviour

    async def hook(self, request: Request) -> Response:
        name = request.path_params["name"]
        self.requests.setdefault(name, []).append(
            {
                "headers": dict(request.headers),
                "body": (await request.body()).decode("utf-8", errors="replace"),
                "time": time.time(),
            }
        )
        behaviour = self._next_behaviour(name)
        mode = behaviour["mode"]
        if mode == "close":
            return CloseWithoutResponse()
        if mode in DEFAULT_DELAY:
            await asyncio.sleep(behaviour.get("delay", DEFAULT_DELAY[mode]))
        status = behaviour.get("status", 500 if mode == "status" else 200)
        headers = {"Location": f"/hook/{name}-redirected"} if 300 <= status < 400 else None
        return PlainTextResponse(behaviour.get("body", "ok"), status_code=status, headers=headers)

    async def set_behaviour(self, request: Request) -> Response:
        options = await request.json()
        self.control(request.path_params["name"], options.pop("mode", "ok"), **options)
        return JSONResponse({"ok": True})

    async def list_received(self, request: Request) -> Response:
        return JSONResponse(self.received(request.path_params["name"]))


def create_receiver(receiver: Receiver | None = None) -> Starlette:
    receiver = receiver or Receiver()
    return Starlette(
        routes=[
            Route("/hook/{name}", receiver.hook, methods=["POST"]),
            Route("/_control/{name}", receiver.set_behaviour, methods=["POST"]),
            Route("/_received/{name}", receiver.list_received, methods=["GET"]),
        ]
    )


app = create_receiver()
