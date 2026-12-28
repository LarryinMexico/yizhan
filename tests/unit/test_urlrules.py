"""Contracts section 7: the checks made when an endpoint is created or updated."""

import pytest

from yizhan.delivery.urlrules import InvalidEndpointUrl, validate_endpoint_url

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com",
        "https://example.com:8443",
        "https://user:pw@example.com",
        "https://10.0.0.1/",
        "https://[::1]/",
        "ftp://example.com",
        "",
        "https://example.com/" + "a" * 2048,
        "https://",
        "https://example.com:99999",
        "https://exa mple.com/",
        "https://2130706433/",  # 127.0.0.1 written as one number
        "https://127.1/",
        "https://0x7f000001/",
    ],
)
def test_urlrules_rejects(url: str):
    with pytest.raises(InvalidEndpointUrl):
        validate_endpoint_url(url, allow_insecure=False)


@pytest.mark.parametrize(
    "url", ["https://example.com/hook", "https://example.com:443/a?b=c", "https://a1.example.io"]
)
def test_urlrules_accepts(url: str):
    validate_endpoint_url(url, allow_insecure=False)


def test_urlrules_insecure_mode_accepts_http_localhost():
    validate_endpoint_url("http://localhost:9000/hook", allow_insecure=True)
    validate_endpoint_url("http://127.0.0.1:9000/hook", allow_insecure=True)


@pytest.mark.parametrize("url", ["ftp://example.com", "", "https://"])
def test_urlrules_insecure_mode_still_needs_http_and_a_host(url: str):
    with pytest.raises(InvalidEndpointUrl):
        validate_endpoint_url(url, allow_insecure=True)
