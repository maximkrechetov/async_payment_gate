import asyncio
import hmac
import json
import os
import re
import shutil
import signal
import socket
import ssl
import subprocess
from contextlib import asynccontextmanager, contextmanager
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from app import webhook_worker
from app.core.config import WebhookSettings, WebhookWorkerSettings
from app.db.models import Currency, PaymentStatus
from app.repositories.webhook_deliveries import WebhookRequest
from app.schemas.events import PaymentWebhookPayload
from app.services import webhook_transport as transport
from app.services.webhook import WebhookNotifier
from app.services.webhook_destination import Destination, resolve_destination


def request(url: str) -> WebhookRequest:
    return WebhookRequest(
        url,
        PaymentWebhookPayload(
            payment_id=uuid4(),
            status=PaymentStatus.SUCCEEDED,
            amount=Decimal("1.00"),
            currency=Currency.USD,
            idempotency_key="synthetic",
            processed_at=None,
        ),
    )


async def test_worker_denies_loopback_before_connect(monkeypatch):
    accepted: list[int] = []
    posts: list[bool] = []

    async def receive(reader, writer):
        accepted.append(1)
        headers = await reader.readuntil(b"\r\n\r\n")
        posts.append(headers.startswith(b"POST /hook "))
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_server(receive, "127.0.0.1", 0) as listener:
        port = listener.sockets[0].getsockname()[1]
        monkeypatch.setenv("NO_PROXY", "*")
        monkeypatch.setenv("WEBHOOK_WORKER_DEV_DESTINATIONS", "[]")
        monkeypatch.setenv("WEBHOOK_WORKER_EXTRA_PORTS", f'[{{"scheme":"http","port":{port}}}]')
        monkeypatch.setattr(signal, "signal", lambda *_: None)

        async def run(worker, stop):
            result = await worker._notifier.send(request(f"http://127.0.0.1:{port}/hook"))
            assert (len(accepted), posts) == (0, [])
            assert result.outcome.value == "policy_rejected"

        monkeypatch.setattr(webhook_worker.WebhookWorker, "run", run)
        async with asyncio.timeout(5):
            await webhook_worker.main()


@asynccontextmanager
async def endpoint(host="127.0.0.1", context=None, response=b"200 OK", location=None, stall=None, closed=None):
    connections: list[str] = []
    requests: list[tuple[bytes, httpx.Headers, bytes]] = []
    active: set[asyncio.StreamWriter] = set()

    async def receive(reader, writer):
        active.add(writer)
        connections.append(writer.get_extra_info("sockname")[0])
        try:
            while line := await reader.readline():
                fields = []
                while (field := await reader.readline()) not in (b"\r\n", b""):
                    key, value = field.split(b":", 1)
                    fields.append((key, value.strip()))
                headers = httpx.Headers(fields)
                body = await reader.readexactly(int(headers["content-length"]))
                requests.append((line, headers, body))
                if stall:
                    stall.set()
                    await reader.read()
                    return
                extra = b"Location: " + location + b"\r\n" if location else b""
                writer.write(
                    b"HTTP/1.1 " + response + b"\r\n" + extra + b"Set-Cookie: token=marker\r\nContent-Length: 0\r\n\r\n"
                )
                await writer.drain()
        except (ConnectionError, ssl.SSLError):
            pass
        finally:
            writer.close()
            active.discard(writer)
            if closed:
                closed.set()

    async with await asyncio.start_server(receive, host, 0, ssl=context) as listener:
        try:
            yield listener.sockets[0].getsockname()[1], connections, requests
        finally:
            for writer in active:
                writer.close()


@contextmanager
def notifier(**kwargs):
    sender = transport.SecureSender(WebhookWorkerSettings(**kwargs), timeout=2.0)
    try:
        yield WebhookNotifier(sender, WebhookSettings(secret="synthetic"))
    finally:
        sender.close()


def pin(monkeypatch: pytest.MonkeyPatch, *addresses: str) -> None:
    # Replace the policy result only. Exercise the real network backend and TLS stack.
    async def resolve(url, *args, **kwargs):
        target = httpx.URL(url)
        assert target.port
        return Destination(url=target, addresses=addresses, port=target.port)

    monkeypatch.setattr(transport, "resolve_destination", resolve)


@pytest.fixture
def tls(tmp_path):
    exe = shutil.which("openssl") or "C:/Program Files/Git/usr/bin/openssl.exe"
    assert Path(exe).is_file()
    cert = tmp_path / "cert.pem"
    key = tmp_path / "key.pem"
    subprocess.run(
        [
            exe,
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-x509",
            "-days",
            "1",
            "-subj",
            "/CN=receiver.invalid",
            "-addext",
            "subjectAltName=DNS:receiver.invalid,IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
        timeout=15,
    )
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert, key)
    names: list[str | None] = []
    server.set_servername_callback(lambda sock, host, ctx: names.append(host))
    return server, ssl.create_default_context(cafile=str(cert)), names


async def test_real_tls_authority_and_verification(monkeypatch, tls):
    server, trust, names = tls
    pin(monkeypatch, "127.0.0.1")
    async with endpoint(context=server) as (port, _, posts):
        url = f"https://receiver.invalid:{port}/hook?q=synthetic"
        with notifier() as client:
            assert (await client.send(request(url))).outcome.value == "unknown"
        assert not posts

        def trusted_context(*, verify, trust_env):
            assert verify is True and trust_env is False
            return trust

        monkeypatch.setattr(httpx, "create_ssl_context", trusted_context)
        with notifier() as client:
            bad, good = await asyncio.gather(
                client.send(request(url.replace("receiver", "other"))), client.send(request(url))
            )
            assert bad.outcome.value == "unknown"
            assert good.outcome.value == "success"
            assert (await client.send(request(url.replace("receiver.invalid", "127.0.0.1")))).outcome.value == "success"
        assert "other.invalid" in names and names.count("receiver.invalid") == 2 and None in names
        assert len(posts) == 2
        line, headers, body = posts[0]
        assert line == b"POST /hook?q=synthetic HTTP/1.1\r\n"
        assert headers["host"] == f"receiver.invalid:{port}"
        assert headers["x-signature"] == "sha256=" + hmac.digest(b"synthetic", body, "sha256").hex()


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
async def test_redirect_proxy_and_cookie_isolation(status, monkeypatch):
    async with endpoint() as (trap_port, trap, _):
        trap_url = f"http://127.0.0.1:{trap_port}"
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            monkeypatch.setenv(name, trap_url)
        monkeypatch.setenv("NO_PROXY", "")
        pin(monkeypatch, "127.0.0.1")
        async with endpoint(response=f"{status} Redirect".encode(), location=trap_url.encode()) as (
            port,
            connections,
            posts,
        ):
            with notifier() as client:
                for _ in range(2):
                    result = await client.send(request(f"http://receiver.invalid:{port}/"))
                    assert result.error == f"http_status_{status}"
            assert len(connections) == len(posts) == 2
            assert not trap and all("cookie" not in headers for _, headers, _ in posts)


async def test_rebinding_and_mixed_records_never_reach_trap(monkeypatch):
    async with endpoint() as (port, connections, posts):
        loop = asyncio.get_running_loop()
        connect = loop.create_connection

        async def local_only(factory, host=None, port=None, **kwargs):
            assert host == "127.0.0.1"
            return await connect(factory, host, port, **kwargs)

        monkeypatch.setattr(loop, "create_connection", local_only)
        calls = []

        def lookup(host, service, *args, **kwargs):
            calls.append(host)
            ips = ["8.8.8.8"] if len(calls) == 1 else ["8.8.8.8", "127.0.0.1"]
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, service)) for ip in ips]

        # The synthetic public address is never supplied to a socket.

        async def local_snapshot(*args, **kwargs):
            checked = await resolve_destination(*args, **kwargs)
            assert checked.addresses == ("8.8.8.8",)
            return Destination(url=checked.url, port=port, addresses=("127.0.0.1",))

        monkeypatch.setattr(transport, "resolve_destination", local_snapshot)
        monkeypatch.setattr(socket, "getaddrinfo", lookup)
        monkeypatch.setenv("WEBHOOK_WORKER_EXTRA_PORTS", json.dumps([{"scheme": "http", "port": port}]))
        with notifier() as client:
            req = request(f"http://receiver.invalid:{port}/hook")
            assert (await client.send(req)).outcome.value == "success"
            assert len(calls) == len(connections) == len(posts) == 1
            assert (await client.send(req)).outcome.value == "policy_rejected"
            assert len(calls) == 2
            assert len(connections) == len(posts) == 1


IPV6_IMAGE = os.getenv("WEBHOOK_TEST_IPV6_IMAGE")
WIRE_TEST = Path(__file__).resolve()


@pytest.mark.parametrize(
    "host", ["127.0.0.1", pytest.param("::1", marks=[pytest.mark.integration] if IPV6_IMAGE else [])]
)
async def test_tcp_fallback_and_numeric_dial(monkeypatch, host):
    if host == "::1" and IPV6_IMAGE:
        # Some Windows hosts forbid native ::1. Execute this same case in a
        # network-isolated Linux test image with the current source mounted.
        assert re.fullmatch("sha256:[0-9a-f]{64}", IPV6_IMAGE)
        root = WIRE_TEST.parents[1]
        await asyncio.to_thread(
            subprocess.run,
            [
                "docker",
                "run",
                "--rm",
                "--network=none",
                "--pull=never",
                "-v",
                f"{root / 'app'}:/code/app:ro",
                "-v",
                f"{WIRE_TEST}:/code/test_wire.py:ro",
                "-e",
                "WEBHOOK_TEST_IPV6_IMAGE=",
                "--entrypoint=python",
                IPV6_IMAGE,
                "-m",
                "pytest",
                "-p",
                "no:cacheprovider",
                "--asyncio-mode=auto",
                "test_wire.py::test_tcp_fallback_and_numeric_dial[::1]",
            ],
            timeout=45,
            check=True,
        )
        return
    async with endpoint(host) as (port, connections, _):
        first = "::1" if host == "127.0.0.1" else "127.0.0.1"
        pin(monkeypatch, first, host)
        dialled = []
        loop = asyncio.get_running_loop()
        original = loop.create_connection

        async def record(factory, host=None, port=None, **kwargs):
            dialled.append((host, port))
            assert host in ("127.0.0.1", "::1")
            if host == first:
                # Inject refusal before TCP to avoid platform-specific SYN retry timing.
                raise ConnectionRefusedError
            return await original(factory, host, port, **kwargs)

        monkeypatch.setattr(loop, "create_connection", record)
        with notifier() as client:
            assert (await client.send(request(f"http://receiver.invalid:{port}/"))).outcome.value == "success"
        assert dialled == [(first, port), (host, port)]
        assert connections == [host]


async def test_cancellation_closes_inflight_connection(monkeypatch):
    started, closed = asyncio.Event(), asyncio.Event()
    pin(monkeypatch, "127.0.0.1")
    async with asyncio.timeout(5), endpoint(stall=started, closed=closed) as (port, connections, posts):
        with notifier() as client:
            task = asyncio.create_task(client.send(request(f"http://receiver.invalid:{port}/hook")))
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await closed.wait()
        assert len(posts) == len(connections) == 1


async def test_tls_cancel_closes_socket_during_handshake(monkeypatch):
    hello, closed = asyncio.Event(), asyncio.Event()
    pin(monkeypatch, "127.0.0.1")

    async def stall(reader, writer):
        try:
            assert await reader.readexactly(1) == b"\x16"
            hello.set()
            await reader.read()
        except ConnectionResetError:
            pass
        finally:
            writer.close()
            closed.set()

    async with asyncio.timeout(5), await asyncio.start_server(stall, "127.0.0.1", 0) as listener:
        port = listener.sockets[0].getsockname()[1]
        with notifier() as client:
            task = asyncio.create_task(client.send(request(f"https://receiver.invalid:{port}/")))
            await hello.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError) as cancelled:
                await task
            # Retain the traceback (including the stream) until the listener observes EOF.
            try:
                await closed.wait()
                assert cancelled.value is not None
            finally:
                listener.abort_clients()


async def test_sensitive_rejection_and_malformed_response(monkeypatch, caplog):
    webhook_worker.configure_worker_logging()
    async with endpoint(response=b"invalid PRIVATE_MARKER") as (port, connections, _):
        monkeypatch.setenv("WEBHOOK_WORKER_EXTRA_PORTS", json.dumps([{"scheme": "http", "port": port}]))
        with notifier() as client:
            denied = await client.send(
                request(f"http://PRIVATE_MARKER:PRIVATE_MARKER@127.0.0.1:{port}/?PRIVATE_MARKER")
            )
            assert denied.outcome.value == "policy_rejected"
            assert not connections
            pin(monkeypatch, "127.0.0.1")
            async with endpoint() as (good_port, _, good_posts):
                result, good = await asyncio.gather(
                    client.send(request(f"http://receiver.invalid:{port}/?PRIVATE_MARKER")),
                    client.send(request(f"http://receiver.invalid:{good_port}/")),
                )
                assert good.outcome.value == "success" and len(good_posts) == 1
            assert result.outcome.value == "unknown"
            assert len(connections) == 1
            assert "PRIVATE_MARKER" not in repr((denied, result)) + caplog.text


async def test_concurrent_same_origin_snapshots(monkeypatch):
    async with endpoint() as (port, connections, posts):
        ready = asyncio.Barrier(2)

        async def resolve(url, *args, **kwargs):
            target = httpx.URL(url)
            await ready.wait()
            addresses = ("127.0.0.1",) if target.path == "/first" else ("::1",)
            return Destination(url=target, port=port, addresses=addresses)

        monkeypatch.setattr(transport, "resolve_destination", resolve)
        with socket.socket(socket.AF_INET6) as refused, notifier() as client:
            refused.bind(("::1", port))
            async with asyncio.timeout(6):
                first, second = await asyncio.gather(
                    *(client.send(request(f"http://receiver.invalid:{port}/{path}")) for path in ("first", "second"))
                )
            assert first.outcome.value == "success"
            assert second.outcome.value == "unknown"
            assert len(connections) == len(posts) == 1
            assert posts[0][0].startswith(b"POST /first ")
