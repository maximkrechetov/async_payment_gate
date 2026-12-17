import asyncio
import socket
import threading
from unittest.mock import AsyncMock

import pytest

from app.core.config import WebhookWorkerSettings
from app.services.webhook_destination import PolicyRejected, ResolutionFailure, Resolver, resolve_destination


def record(ip: str, port: int = 80):
    if ":" in ip:
        return (socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, port, 0, 0))
    return (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, port))


@pytest.mark.parametrize(
    "host",
    [
        "0.0.0.0",
        "10.0.0.1",
        "100.64.0.0",
        "100.127.255.255",
        "127.0.0.1",
        "169.254.1.1",
        "172.16.0.1",
        "192.0.0.9",
        "192.0.2.1",
        "192.31.196.1",
        "192.52.193.1",
        "192.88.99.1",
        "192.168.1.1",
        "192.175.48.1",
        "198.18.0.1",
        "198.51.100.1",
        "203.0.113.1",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "[::]",
        "[::1]",
        "[::ffff:127.0.0.1]",
        "[64:ff9b::1]",
        "[2001:3::1]",
        "[2001:db8::1]",
        "[2002::1]",
        "[2620:4f:8000::1]",
        "[3fff::1]",
        "[fc00::1]",
        "[fe80::1]",
        "[ff02::1]",
        "[fe80::1%25zone]",
        "127.1",
        "0x7f000001",
        "2130706433",
        "0177.0.0.1",
        "[::1]x",
        "[::1]:-1",
        "user:dummy@receiver.invalid",
        "@receiver.invalid",
        "receiver.invalid:",
        "receiver.invalid:0",
        "receiver.invalid:65536",
        "receiver.invalid:443",
        "receiver.invalid.",
        "a..b",
        "-bad.invalid",
        "xn--a.invalid",
        "localhost",
        "webhook:9000",
        "receiver.invalid\\foo",
        "é.invalid",
    ],
)
async def test_forbidden_authority_never_resolves(host):
    resolver = AsyncMock()
    with pytest.raises(PolicyRejected):
        await resolve_destination(f"http://{host}/", WebhookWorkerSettings(), resolver, 1)
    resolver.lookup.assert_not_called()


@pytest.mark.parametrize(
    "answers",
    [["127.0.0.1", "8.8.8.8"], ["8.8.8.8", "::1"], ["::ffff:10.1.2.3", "8.8.8.8"], ["bad", "8.8.8.8", "127.0.0.1"]],
)
async def test_mixed_answers_reject_entire_set(answers):
    resolver = AsyncMock()
    resolver.lookup.return_value = [record(ip) for ip in answers]
    with pytest.raises(PolicyRejected):
        await resolve_destination("http://receiver.invalid", WebhookWorkerSettings(), resolver, 1)


async def test_dns_snapshot_order_and_mapping():
    resolver = AsyncMock()
    resolver.lookup.return_value = [record(ip) for ip in ("::ffff:8.8.8.8", "8.8.8.8", "2606:4700:4700::1111")]
    result = await resolve_destination("http://XN--BCHER-KVA.invalid/path?a=1", WebhookWorkerSettings(), resolver, 1)
    resolver.lookup.assert_awaited_once_with("xn--bcher-kva.invalid", 80)
    assert result.addresses == ("8.8.8.8", "2606:4700:4700::1111")
    assert result.url.raw_path == b"/path?a=1"


@pytest.mark.parametrize("answers", [[], [record("8.8.8.8", 443)], [record("::ffff:8.8.8.8%0")], [record("bad")]])
async def test_unusable_answer_fails_closed(answers):
    resolver = AsyncMock()
    resolver.lookup.return_value = answers
    with pytest.raises(ResolutionFailure) as failure:
        await resolve_destination("http://receiver.invalid", WebhookWorkerSettings(), resolver, 1)
    assert failure.value.code == "dns_unavailable"
    assert not failure.value.permanent


@pytest.mark.parametrize("error", [socket.EAI_NONAME, socket.EAI_AGAIN, socket.EAI_FAIL, -99999])
async def test_ambiguous_lookup_uses_budget(error):
    resolver = AsyncMock()
    resolver.lookup.side_effect = socket.gaierror(error, "synthetic_marker")
    with pytest.raises(ResolutionFailure) as failure:
        await resolve_destination("http://receiver.invalid", WebhookWorkerSettings(), resolver, 1)
    assert failure.value.code == "dns_unavailable"
    assert not failure.value.permanent
    assert "synthetic_marker" not in str(failure.value)


async def test_explicit_nodata(monkeypatch):
    monkeypatch.setattr(socket, "EAI_NODATA", -99999, raising=False)
    resolver = AsyncMock()
    resolver.lookup.side_effect = socket.gaierror(-99999, "synthetic_marker")
    with pytest.raises(ResolutionFailure) as failure:
        await resolve_destination("http://receiver.invalid", WebhookWorkerSettings(), resolver, 1)
    assert failure.value.permanent and failure.value.code == "dns_no_address"


@pytest.mark.parametrize("cancel", [True, False])
async def test_dns_slot_held_until_os_lookup_finishes(monkeypatch, cancel):
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    calls = []

    def blocking(*args):
        calls.append(args)
        loop.call_soon_threadsafe(started.set)
        assert release.wait(5)
        return [record("8.8.8.8")]

    monkeypatch.setattr(socket, "getaddrinfo", blocking)
    resolver = Resolver(1)
    try:
        async with asyncio.timeout(3):
            task = asyncio.create_task(
                resolve_destination("http://receiver.invalid", WebhookWorkerSettings(), resolver, 2 if cancel else 0.1)
            )
            await started.wait()
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                with pytest.raises(ResolutionFailure, match="dns_timeout"):
                    await task
            with pytest.raises(ResolutionFailure, match="dns_unavailable"):
                await resolver.lookup("second.invalid", 80)
            assert len(calls) == 1
    finally:
        release.set()
        resolver.close()


async def test_demo_requires_exact_pinned_set(monkeypatch):
    monkeypatch.setenv(
        "WEBHOOK_WORKER_DEV_DESTINATIONS", '[{"scheme":"http","host":"webhook","port":9000,"addresses":["172.18.0.2"]}]'
    )
    settings = WebhookWorkerSettings()
    resolver = AsyncMock()
    resolver.lookup.return_value = [record("172.18.0.2", 9000)]
    target = await resolve_destination("http://webhook:9000/hook", settings, resolver, 1)
    assert target.addresses == ("172.18.0.2",)
    for url in ("http://other.invalid:9000", "https://webhook:9000", "http://webhook:9001", "http://172.18.0.2:9000"):
        with pytest.raises(PolicyRejected):
            await resolve_destination(url, settings, resolver, 1)
    for ip in ("172.18.0.3", "::ffff:172.18.0.2", "8.8.8.8"):
        resolver.lookup.return_value = [record("172.18.0.2", 9000), record(ip, 9000)]
        with pytest.raises(PolicyRejected):
            await resolve_destination("http://webhook:9000", settings, resolver, 1)
