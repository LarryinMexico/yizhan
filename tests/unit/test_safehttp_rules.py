"""Contracts section 7: which addresses a delivery may connect to."""

import pytest

from yizhan.delivery.safehttp import is_allowed_address

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.1.2.3",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "::1",
        "fc00::1",
        "::ffff:10.0.0.1",
        "0.0.0.0",
        "100.64.0.1",  # carrier-grade NAT
        # Python calls these "global", so they need their own checks.
        "224.0.0.1",
        "ff02::1",
        "fec0::1",
        "64:ff9b::a00:1",  # NAT64 form of 10.0.0.1
        "::10.0.0.1",
        "not an address",
    ],
)
def test_blocked_addresses(address: str):
    assert not is_allowed_address(address)


@pytest.mark.parametrize("address", ["1.1.1.1", "2606:4700:4700::1111", "::ffff:1.1.1.1"])
def test_allowed_addresses(address: str):
    assert is_allowed_address(address)
