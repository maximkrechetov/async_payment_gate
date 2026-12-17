"""One checked DNS snapshot and one HTTP/1.1 connection per reservation."""

import asyncio
import ssl
from collections.abc import Iterable
from contextvars import ContextVar
from ipaddress import ip_address

import httpcore
import httpx

from app.core.config import WebhookWorkerSettings
from app.services.webhook_destination import Destination, PolicyRejected, Resolver, resolve_destination

# The outer attempt timeout can win the race with the nested resolution timeout.
resolving = ContextVar("webhook_resolving", default=False)


class PinnedBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, destination: Destination) -> None:
        self._destination = destination
        self._used = False
        self.stream: httpcore.AsyncNetworkStream | None = None

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109 - required by httpcore.AsyncNetworkBackend
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        target = self._destination
        if (
            self._used
            or host.encode("ascii") != target.url.raw_host
            or port != target.port
            or local_address is not None
        ):
            raise RuntimeError("unexpected webhook connection")
        self._used = True
        backend = httpcore.AnyIOBackend()
        loop = asyncio.get_running_loop()
        if timeout is None:
            raise RuntimeError("missing webhook connect timeout")
        deadline = loop.time() + timeout
        for address in target.addresses:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise httpcore.ConnectTimeout()
            # Canonical numeric strings take AnyIO's literal-only path. Never delegate a name.
            if "%" in address or str(ip_address(address)) != address:
                raise RuntimeError("invalid webhook snapshot")
            try:
                self.stream = await backend.connect_tcp(address, port, timeout=remaining)
                return self.stream
            except (httpcore.ConnectError, httpcore.ConnectTimeout):
                continue
        raise httpcore.ConnectError()


class PinnedTransport(httpx.AsyncBaseTransport):
    def __init__(self, target: Destination, context: ssl.SSLContext, timeout: float) -> None:
        self._target = target
        self._context = context
        self._timeout = timeout
        self._backend = PinnedBackend(target)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = self._target.url
        if (
            request.method != "POST"
            or request.url != url
            or request.headers.get_list("host") != [url.netloc.decode("ascii")]
        ):
            raise RuntimeError("unexpected webhook authority")
        origin = httpcore.URL(scheme=url.raw_scheme, host=url.raw_host, port=self._target.port, target=url.raw_path)
        try:
            async with httpcore.AsyncConnectionPool(
                ssl_context=self._context,
                max_connections=1,
                max_keepalive_connections=0,
                http2=False,
                retries=0,
                network_backend=self._backend,
            ) as pool:
                response = await pool.request(
                    b"POST",
                    origin,
                    headers=request.headers.raw,
                    content=await request.aread(),
                    extensions={"timeout": httpx.Timeout(self._timeout).as_dict()},
                )
                # Only status affects delivery. Do not parse attacker-controlled redirects or cookies.
                return httpx.Response(response.status)
        except (httpcore.NetworkError, httpcore.ProtocolError, httpcore.TimeoutException, OSError):
            raise httpx.TransportError("webhook transport failed") from None
        except asyncio.CancelledError:
            # Until TLS finishes, the pool does not yet own the connected stream.
            if self._backend.stream is not None:
                await self._backend.stream.aclose()
            raise


class SecureSender:
    def __init__(self, config: WebhookWorkerSettings, timeout: float) -> None:
        self._config = config
        self._timeout = timeout
        self._context = httpx.create_ssl_context(verify=True, trust_env=False)
        self._resolver = Resolver(config.concurrency)

    def close(self) -> None:
        self._resolver.close()

    async def __call__(self, url: str, *, content: bytes, headers: dict[str, str]) -> httpx.Response:
        resolving.set(True)
        try:
            target = await resolve_destination(url, self._config, self._resolver, self._timeout)
        except asyncio.CancelledError:
            # Leave the phase visible to the enclosing worker timeout in this task.
            raise
        except Exception:
            resolving.set(False)
            raise
        resolving.set(False)
        transport = PinnedTransport(target, self._context, self._timeout)
        async with httpx.AsyncClient(
            transport=transport, timeout=self._timeout, trust_env=False, follow_redirects=False
        ) as client:
            try:
                return await client.post(target.url, content=content, headers=headers)
            except httpx.InvalidURL:
                raise PolicyRejected from None
