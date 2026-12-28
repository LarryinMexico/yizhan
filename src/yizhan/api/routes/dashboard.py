"""The delivery log page: three static files, no build step."""

from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import FileResponse

FILES = Path(__file__).resolve().parents[2] / "dashboard"

# Only our own script and style may run or load, and the page may only call our own API.
# This limits the damage if untrusted text ever reached the page as HTML.
HEADERS = {
    "Content-Security-Policy": (
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}

router = APIRouter(prefix="/dashboard", include_in_schema=False)


def _file(name: str, media_type: str) -> FileResponse:
    return FileResponse(FILES / name, media_type=media_type, headers=HEADERS)


@router.get("")
async def page() -> FileResponse:
    return _file("index.html", "text/html")


@router.get("/dashboard.js")
async def script() -> FileResponse:
    return _file("dashboard.js", "text/javascript")


@router.get("/dashboard.css")
async def style() -> FileResponse:
    return _file("dashboard.css", "text/css")
