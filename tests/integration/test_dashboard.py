"""The delivery log page (task 3.5)."""

import httpx
import pytest

pytestmark = pytest.mark.integration


async def test_dashboard_served(client: httpx.AsyncClient):
    response = await client.get("/dashboard")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    policy = response.headers["content-security-policy"]
    assert "script-src 'self'" in policy
    assert "unsafe" not in policy


@pytest.mark.parametrize(
    ("name", "content_type"),
    [("dashboard.js", "text/javascript"), ("dashboard.css", "text/css")],
)
async def test_dashboard_assets(client: httpx.AsyncClient, name: str, content_type: str):
    page = await client.get("/dashboard")
    response = await client.get(f"/dashboard/{name}")

    assert f"/dashboard/{name}" in page.text
    assert response.status_code == 200
    assert response.headers["content-type"].startswith(content_type)


async def test_dashboard_has_no_inline_code_and_never_parses_data_as_html(
    client: httpx.AsyncClient,
):
    page = (await client.get("/dashboard")).text
    script = (await client.get("/dashboard/dashboard.js")).text

    assert "<style" not in page and "style=" not in page
    assert page.count("<script") == 1 and '<script src="/dashboard/dashboard.js"' in page
    assert "innerHTML" not in script and "insertAdjacentHTML" not in script
