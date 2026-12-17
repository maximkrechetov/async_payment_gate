import asyncio
import re
import socket
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from ipaddress import IPv4Address, IPv6Address, ip_address, ip_network
from threading import BoundedSemaphore
from urllib.parse import urlsplit

import httpx
from pydantic import AnyHttpUrl

from app.core.config import WebhookWorkerSettings

type Address = IPv4Address | IPv6Address
type Record = tuple[int, int, int, str, tuple[str, int] | tuple[str, int, int, int] | tuple[int, bytes]]

_DENIED = tuple(
    ip_network(n)
    for n in [
        "0.0.0.0/8",
        "10.0.0.0/8",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.0.0.0/24",
        "192.0.2.0/24",
        "192.31.196.0/24",
        "192.52.193.0/24",
        "192.88.99.0/24",
        "192.168.0.0/16",
        "192.175.48.0/24",
        "198.18.0.0/15",
        "198.51.100.0/24",
        "203.0.113.0/24",
        "224.0.0.0/4",
        "240.0.0.0/4",
        "2001::/23",
        "2001:db8::/32",
        "2002::/16",
        "2620:4f:8000::/48",
        "3fff::/20",
    ]
)
_UNICAST = ip_network("2000::/3")
_DEFAULTS = {"http": 80, "https": 443}


@dataclass(frozen=True, slots=True)
class Destination:
    url: httpx.URL
    addresses: tuple[str, ...]
    port: int


class PolicyRejected(Exception):
    pass


class ResolutionFailure(Exception):
    def __init__(self, code: str = "dns_unavailable", permanent: bool = False) -> None:
        super().__init__(code)
        self.code = code
        self.permanent = permanent


class Resolver:
    """Hold capacity until the OS call actually completes, even after timeout."""

    def __init__(self, concurrency: int) -> None:
        self._pool = ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="webhook-dns")
        self._capacity = BoundedSemaphore(concurrency)

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)

    async def lookup(self, host: str, port: int) -> list[Record]:
        if not self._capacity.acquire(blocking=False):
            raise ResolutionFailure
        try:
            future = self._pool.submit(
                socket.getaddrinfo, host, port, socket.AF_UNSPEC, socket.SOCK_STREAM, socket.IPPROTO_TCP, 0
            )
        except RuntimeError:
            self._capacity.release()
            raise ResolutionFailure from None
        future.add_done_callback(lambda _: self._capacity.release())
        records = await asyncio.wrap_future(future)
        return list(records)


def _public(addr: Address) -> bool:
    if isinstance(addr, IPv6Address) and (addr not in _UNICAST or addr.is_site_local):
        return False
    return addr.is_global and not (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_unspecified
        or addr.is_reserved
        or any(addr in network for network in _DENIED)
    )


def _checked(addr: Address, pins: tuple[str, ...]) -> str:
    if isinstance(addr, IPv6Address) and addr.ipv4_mapped is not None:
        if pins:
            raise PolicyRejected
        addr = addr.ipv4_mapped
    if pins:
        if str(addr) not in pins:
            raise PolicyRejected
    elif not _public(addr):
        raise PolicyRejected
    return str(addr)


def _parse(url: str) -> tuple[httpx.URL, str, int]:
    if re.search(r"[\s\x00-\x1f\x7f-\x9f\\]", url):
        raise PolicyRejected
    parts = urlsplit(url)
    if parts.scheme not in _DEFAULTS or not re.fullmatch(
        r"(?:\[[a-fA-F0-9:.]+\]|[a-zA-Z0-9.-]+)(?::[0-9]+)?", parts.netloc
    ):
        raise PolicyRejected
    host = parts.hostname
    default = _DEFAULTS[parts.scheme]
    port = parts.port if parts.port is not None else default
    parsed = httpx.URL(url)
    if (
        not host
        or not port
        or parsed.scheme != parts.scheme
        or parsed.raw_host != host.encode("ascii")
        or (parsed.port or default) != port
    ):
        raise PolicyRejected
    return parsed, host, port


def _validate_name(host: str, pins: tuple[str, ...]) -> None:
    labels = host.split(".")
    if len(host) > 253 or (len(labels) == 1 and not pins):
        raise PolicyRejected
    if all(re.fullmatch(r"(?:[0-9]+|0x[0-9a-f]+)", label) for label in labels):
        raise PolicyRejected
    for label in labels:
        if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label):
            raise PolicyRejected
    if any(label.startswith("xn--") for label in labels):
        try:
            canonical = AnyHttpUrl(f"http://{host}/").host
        except ValueError:
            raise PolicyRejected from None
        if canonical != host:
            raise PolicyRejected


def _record(record: Record, port: int) -> Address:
    family, kind, protocol, _, sa = record
    if (
        kind != socket.SOCK_STREAM
        or protocol != socket.IPPROTO_TCP
        or sa[1] != port
        or not isinstance(sa[0], str)
        or "%" in sa[0]
    ):
        raise ValueError
    addr = ip_address(sa[0])
    if isinstance(addr, IPv4Address):
        if family != socket.AF_INET or len(sa) != 2:
            raise ValueError
    elif family != socket.AF_INET6 or sa[2:] != (0, 0):
        raise ValueError
    return addr


async def resolve_destination(
    url: str, settings: WebhookWorkerSettings, resolver: Resolver, dns_timeout: float
) -> Destination:
    try:
        parsed, host, port = _parse(url)
    except (ValueError, httpx.InvalidURL):
        raise PolicyRejected from None
    pins = next(
        (d.addresses for d in settings.dev_destinations if (d.host, d.scheme, d.port) == (host, parsed.scheme, port)),
        (),
    )
    if (
        not pins
        and port != _DEFAULTS[parsed.scheme]
        and not any(p.scheme == parsed.scheme and p.port == port for p in settings.extra_ports)
    ):
        raise PolicyRejected
    try:
        literal = ip_address(host)
    except ValueError:
        _validate_name(host, pins)
    else:
        return Destination(parsed, (_checked(literal, pins),), port)

    try:
        async with asyncio.timeout(dns_timeout):
            records = await resolver.lookup(host, port)
    except TimeoutError:
        raise ResolutionFailure("dns_timeout") from None
    except socket.gaierror as exc:
        # NONAME is ambiguous across system resolvers. Only explicit NODATA is definitive.
        if hasattr(socket, "EAI_NODATA") and socket.EAI_NODATA != socket.EAI_NONAME and exc.errno == socket.EAI_NODATA:
            raise ResolutionFailure("dns_no_address", permanent=True) from None
        raise ResolutionFailure from None
    except (OSError, UnicodeError):
        raise ResolutionFailure from None

    addresses: dict[str, None] = {}
    malformed = False
    for record in records:
        try:
            address = _record(record, port)
        except (ValueError, TypeError, IndexError):
            malformed = True
            continue
        addresses[_checked(address, pins)] = None
    if malformed or not addresses:
        raise ResolutionFailure
    return Destination(parsed, tuple(addresses), port)
