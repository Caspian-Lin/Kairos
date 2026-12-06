"""Validate public HTTP(S) URLs and resolved socket addresses."""

import ipaddress

from yarl import URL

_SPECIAL_IPV4 = ipaddress.IPv4Network("192.0.0.0/24")
_TRANSITION_NETWORKS = tuple(
    ipaddress.IPv6Network(block) for block in ("2001::/23", "2002::/16", "3fff::/20")
)


def check_public_address(address: str) -> None:
    ip = ipaddress.ip_address(address)
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            check_public_address(str(ip.ipv4_mapped))
            return
        # Limit native IPv6 to global unicast, excluding transition and documentation prefixes.
        if (
            ip.scope_id is not None
            or ip.packed[0] & 0xE0 != 0x20
            or any(ip in network for network in _TRANSITION_NETWORKS)
        ):
            raise OSError("Non-public web address")
    elif ip in _SPECIAL_IPV4:
        raise OSError("Non-public web address")
    if (
        not ip.is_global
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_private
        or ip.is_unspecified
    ):
        raise OSError("Non-public web address")


def public_url(raw: str) -> URL:
    if len(raw) > 2048 or any(char.isspace() or ord(char) < 32 for char in raw) or "\\" in raw:
        raise ValueError("Invalid web URL")
    url = URL(raw)
    host = url.raw_host
    if (
        url.scheme not in {"http", "https"}
        or not host
        or url.raw_user is not None
        or url.raw_password is not None
        or "%" in host
        or not 1 <= (url.port or 0) <= 65535
    ):
        raise ValueError("Expected an HTTP(S) URL without credentials")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass  # Every DNS result is checked before a socket is opened.
    else:
        check_public_address(host)
    return url.with_fragment(None)
