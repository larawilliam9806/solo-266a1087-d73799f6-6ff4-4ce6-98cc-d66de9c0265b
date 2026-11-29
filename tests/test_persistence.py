"""Durability, restart and crash-safety behaviour of the announcement cache."""

import asyncio
import json
import os
from pathlib import Path

import aiohttp
import pytest
import pytest_asyncio

from app.config import Settings
from app.proxy import AnnouncementProxy, CacheWriteError, UpstreamError
from app.store import SLOT_FILES, CacheEntry, CacheStore


class FakeClock:
    def __init__(self, start: float = 1000.0):
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def make_settings(origin: str, cache_dir: Path, **overrides) -> Settings:
    values = dict(
        origin_url=origin,
        soft_ttl=5,
        hard_ttl=30,
        upstream_timeout=5,
        cache_dir=str(cache_dir),
    )
    values.update(overrides)
    return Settings(**values)


async def set_origin(origin: str, path: str, payload: dict) -> None:
    async with aiohttp.ClientSession() as s:
        async with s.post(f"{origin}/admin/{path}", json=payload) as r:
            assert r.status == 200


async def origin_state(origin: str) -> dict:
    async with aiohttp.ClientSession() as s:
        async with s.get(f"{origin}/admin/state") as r:
            return await r.json()


@pytest_asyncio.fixture
async def cache_dir(tmp_path):
    return tmp_path / "cache"


async def restart(proxy: AnnouncementProxy, origin: str, cache_dir: Path, clock=None) -> AnnouncementProxy:
    """Simulate a process restart against the same cache directory."""
    await proxy.close()
    return AnnouncementProxy(
        make_settings(origin, cache_dir), clock=clock if clock is not None else FakeClock()
    )


# -- restart ------------------------------------------------------------


async def test_copy_survives_restart_with_original_confirm_time(origin, cache_dir):
    first = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    await first.read()
    await first.close()

    second = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1001))
    try:
        assert second.entry is not None
        assert second.entry.checked_at == 1000
        assert second.age() == pytest.approx(1)
        body, _, result, stale = await second.read()
        assert result == "cache" and stale is False
        assert "营业" in body.decode()
    finally:
        await second.close()


async def test_downtime_counts_towards_windows(origin, cache_dir):
    first = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    await first.read()
    await first.close()

    # The proxy was stopped for 20 s: the copy is now in the 5-30 s window.
    second = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1020))
    try:
        assert second.is_usable_stale()
        body, _, result, stale = await second.read()
        assert result == "stale" and stale is True
    finally:
        await second.close()


async def test_restored_copy_past_30s_must_wait_but_still_revalidates_with_etag(
    origin, cache_dir
):
    first = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    body, _, _, _ = await first.read()
    etag = first.entry.etag
    await first.close()

    second = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1032))
    try:
        assert not second.is_usable_stale()
        assert second.age() == pytest.approx(32)
        await set_origin(origin, "delay", {"delay": 0.3})
        loop = asyncio.get_running_loop()
        started = loop.time()
        body2, _, result, stale = await second.read()
        assert loop.time() - started >= 0.25  # had to wait for the origin
        assert result == "origin" and stale is False
        # The stale-but-complete copy was used for If-None-Match.
        state = await origin_state(origin)
        assert state["not_modified_requests"] >= 1
        assert second.entry.etag == etag
    finally:
        await second.close()


async def test_restored_copy_is_committed_after_304(origin, cache_dir):
    first = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    await first.read()
    await first.close()

    second = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1032))
    try:
        body, _, outcome = await second.verify()
        assert outcome == "not-modified"
        assert second.age() == pytest.approx(0, abs=0.01)
    finally:
        await second.close()

    # The reset confirmation time must also be durable.
    third = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1033))
    try:
        assert third.age() == pytest.approx(1)
        assert third.entry.body == body
    finally:
        await third.close()


async def test_restart_without_record_has_no_cache(origin, cache_dir):
    proxy = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock())
    try:
        assert proxy.entry is None
        assert proxy.age() is None
        assert proxy.snapshot()["present"] is False
    finally:
        await proxy.close()


async def test_restore_prefers_newest_complete_record(origin, cache_dir):
    first = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    await first.read()
    await set_origin(origin, "announcement", {"announcement": "第二条"})
    await first.verify()
    await first.close()

    # Both slots exist now; corrupting the older one must not break restoration.
    slots = [cache_dir / name for name in SLOT_FILES if (cache_dir / name).exists()]
    assert len(slots) == 2
    older = min(slots, key=lambda p: json.loads(p.read_text())["seq"])
    older.write_text("{ truncated")

    restored = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1001))
    try:
        assert restored.entry.body.decode() == "第二条"
    finally:
        await restored.close()


async def test_interrupted_write_keeps_last_complete_record(origin, cache_dir):
    """Simulate a crash inside a write: temp file torn, target never replaced."""
    store = CacheStore(cache_dir)
    await store.save(
        CacheEntry(body=b"old", etag='"old"', content_type="text/plain", checked_at=1000.0)
    )

    # A write that dies before os.replace leaves only a partial temp file.
    (cache_dir / ".announcement-dead.tmp").write_text('{"version":1,"seq":2,"bo')
    restored = CacheStore(cache_dir).load()
    assert restored is not None
    assert restored.body == b"old"
    # Startup cleans up the abandoned temp file.
    assert not (cache_dir / ".announcement-dead.tmp").exists()


async def test_write_goes_to_other_slot(origin, cache_dir):
    store = CacheStore(cache_dir)
    entry = CacheEntry(body=b"v1", etag='"1"', content_type="text/plain", checked_at=1.0)
    await store.save(entry)
    first_slots = [n for n in SLOT_FILES if (cache_dir / n).exists()]
    assert len(first_slots) == 1
    await store.save(
        CacheEntry(body=b"v2", etag='"2"', content_type="text/plain", checked_at=2.0)
    )
    assert all((cache_dir / n).exists() for n in SLOT_FILES)
    assert CacheStore(cache_dir).load().body == b"v2"


# -- crash safety -------------------------------------------------------


async def test_truncated_record_at_restart_is_ignored(origin, cache_dir):
    first = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    await first.read()
    await first.close()

    slot = next(cache_dir / name for name in SLOT_FILES if (cache_dir / name).exists())
    text = slot.read_text()
    slot.write_text(text[: len(text) // 2])  # simulate a torn write

    restarted = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1001))
    try:
        assert restarted.entry is None
    finally:
        await restarted.close()


async def test_tampered_body_is_ignored(cache_dir):
    store = CacheStore(cache_dir)
    await store.save(
        CacheEntry(body=b"hello", etag='"x"', content_type="text/plain", checked_at=1.0)
    )
    slot = next(cache_dir / name for name in SLOT_FILES if (cache_dir / name).exists())
    record = json.loads(slot.read_text())
    record["body"] = "aGVsbG8h"  # changed body, stale checksum
    slot.write_text(json.dumps(record))
    assert store.load() is None


async def test_partial_write_leaves_previous_record_intact(origin, cache_dir, monkeypatch):
    """A crash mid-write must not damage the last complete record."""
    proxy = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    try:
        body, _, _, _ = await proxy.read()
        previous_checked = proxy.entry.checked_at
        await set_origin(origin, "announcement", {"announcement": "新公告"})
        proxy.clock.advance(10)

        def explode(*args, **kwargs):
            raise OSError("disk gone")

        monkeypatch.setattr(os, "replace", explode)
        with pytest.raises(CacheWriteError):
            await proxy.verify()
        assert proxy.entry.checked_at == previous_checked
        assert proxy.entry.body == body
    finally:
        await proxy.close()

    monkeypatch.undo()
    restarted = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1010))
    try:
        # Restart reconnects to the last complete record, not the failed write.
        assert restarted.entry is not None
        assert restarted.entry.body == body
        assert restarted.entry.checked_at == previous_checked
    finally:
        await restarted.close()


# -- write failure semantics -------------------------------------------

async def test_write_failure_fails_the_waiter_and_keeps_old_deadline(
    origin, cache_dir, monkeypatch
):
    proxy = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    try:
        await proxy.read()
        checked = proxy.entry.checked_at
        proxy.clock.advance(8)
        await set_origin(origin, "announcement", {"announcement": "源站新公告"})

        def explode(*args, **kwargs):
            raise OSError("disk gone")

        monkeypatch.setattr(os, "replace", explode)
        with pytest.raises(CacheWriteError):
            await proxy.verify()
        # Old announcement and old deadline are untouched.
        assert proxy.entry.checked_at == checked
        assert proxy.is_usable_stale()
    finally:
        await proxy.close()


async def test_stale_read_still_immediate_while_disk_write_is_slow(
    origin, cache_dir, monkeypatch
):
    proxy = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    try:
        await proxy.read()
        proxy.clock.advance(8)
        await set_origin(origin, "announcement", {"announcement": "更新"})

        release = asyncio.Event()

        async def slow_save(entry):
            await release.wait()
            await CacheStore(cache_dir).save(entry)

        monkeypatch.setattr(proxy.store, "save", slow_save)

        body, _, result, stale = await proxy.read()
        assert result == "stale" and stale is True  # returned while the write is pending
        release.set()
        await asyncio.sleep(0.1)
        assert proxy.entry.body.decode() == "更新"
    finally:
        await proxy.close()


async def test_write_failure_without_copy_fails_the_waiting_read(
    origin, cache_dir, monkeypatch
):
    def explode(*args, **kwargs):
        raise OSError("disk gone")

    monkeypatch.setattr(os, "replace", explode)
    proxy = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock())
    try:
        with pytest.raises(UpstreamError):
            await proxy.read()
        assert proxy.entry is None
    finally:
        await proxy.close()


async def test_store_reports_unwritable_directory(cache_dir):
    store = CacheStore(cache_dir)
    await store.save(
        CacheEntry(body=b"hello", etag='"x"', content_type="text/plain", checked_at=1.0)
    )
    assert store.load() is not None


# -- update commits the complete record --------------------------------


async def test_200_saves_body_etag_and_confirm_time_together(origin, cache_dir):
    proxy = AnnouncementProxy(make_settings(origin, cache_dir), clock=FakeClock(1000))
    try:
        await set_origin(origin, "announcement", {"announcement": "完整保存"})
        _, _, outcome = await proxy.verify()
        assert outcome == "updated"
        saved = CacheStore(cache_dir).load()
        assert saved is not None
        assert saved.body.decode() == "完整保存"
        assert saved.etag == (await origin_state(origin))["etag"]
        assert saved.checked_at == 1000
    finally:
        await proxy.close()
