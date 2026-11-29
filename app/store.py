"""Crash-safe on-disk storage for the cached announcement.

Records live in two alternating slots.  A record is written to a temp file,
fsynced and then published with an atomic ``os.replace`` into the slot that
does *not* hold the currently known-good record, so an interrupted write can
never destroy the last complete record.  Every record also carries a
monotonically increasing sequence number.

On startup the newest *complete* record wins.  Missing, truncated, corrupt or
torn records are ignored; if no valid record exists the cache is treated as
empty.  The confirmation timestamp stored here is wall-clock time, so it keeps
advancing while the service is stopped.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import logging
import math
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

RECORD_VERSION = 1
SLOT_FILES = ("announcement-a.json", "announcement-b.json")


class CacheStoreError(Exception):
    """A confirmed announcement could not be persisted."""


@dataclass
class CacheEntry:
    body: bytes
    etag: str | None
    content_type: str
    checked_at: float


class CacheStore:
    """Two-slot, atomically replaced cache directory."""

    def __init__(self, directory: str | os.PathLike[str]):
        self.directory = Path(directory)
        self._seq = 0
        # Slot holding the record we loaded or last wrote; the next write goes
        # to the other slot so this one survives an interrupted write.
        self._active_slot: int | None = None

    # -- loading ---------------------------------------------------------

    def load(self) -> CacheEntry | None:
        """Return the newest complete record, or None."""
        self._remove_stale_temps()
        best: tuple[int, float, int, CacheEntry] | None = None
        for index, name in enumerate(SLOT_FILES):
            path = self.directory / name
            if not path.exists():
                continue
            try:
                seq, saved_at, entry = self._read_slot(path)
            except (OSError, ValueError, TypeError) as exc:
                logger.warning("ignoring invalid cache record %s: %s", path, exc)
                continue
            if best is None or (seq, saved_at) > (best[0], best[1]):
                best = (seq, saved_at, index, entry)
        if best is None:
            return None
        self._seq = best[0]
        self._active_slot = best[2]
        return best[3]

    def _remove_stale_temps(self) -> None:
        """Drop temp files left behind by an interrupted write (startup only)."""
        try:
            leftovers = list(self.directory.glob(".announcement-*.tmp"))
        except OSError:
            return
        for path in leftovers:
            try:
                path.unlink()
            except OSError:
                pass

    def _read_slot(self, path: Path) -> tuple[int, float, CacheEntry]:
        raw = path.read_text(encoding="utf-8")
        record = json.loads(raw)
        if not isinstance(record, dict):
            raise ValueError("record is not a JSON object")
        if record.get("version") != RECORD_VERSION:
            raise ValueError("unsupported record version")

        seq = record.get("seq")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
            raise ValueError("invalid sequence number")

        body_b64 = record.get("body")
        if not isinstance(body_b64, str):
            raise ValueError("invalid body")
        try:
            body = base64.b64decode(body_b64, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ValueError("body is not valid base64") from exc

        digest = record.get("body_sha256")
        if not isinstance(digest, str) or hashlib.sha256(body).hexdigest() != digest:
            raise ValueError("body checksum mismatch")

        etag = record.get("etag")
        if etag is not None and not isinstance(etag, str):
            raise ValueError("invalid etag")

        content_type = record.get("content_type")
        if not isinstance(content_type, str):
            raise ValueError("invalid content type")

        checked_at = record.get("checked_at")
        if (
            isinstance(checked_at, bool)
            or not isinstance(checked_at, (int, float))
            or not math.isfinite(checked_at)
        ):
            raise ValueError("invalid confirmation timestamp")

        saved_at = record.get("saved_at")
        if (
            isinstance(saved_at, bool)
            or not isinstance(saved_at, (int, float))
            or not math.isfinite(saved_at)
        ):
            saved_at = 0.0

        return (
            seq,
            float(saved_at),
            CacheEntry(
                body=body,
                etag=etag,
                content_type=content_type,
                checked_at=float(checked_at),
            ),
        )

    # -- saving ----------------------------------------------------------

    async def save(self, entry: CacheEntry) -> None:
        """Persist one complete record, off the event loop."""
        await asyncio.to_thread(self._save_sync, entry)

    def _save_sync(self, entry: CacheEntry) -> None:
        seq = self._seq + 1
        slot = 0 if self._active_slot is None else (self._active_slot + 1) % len(SLOT_FILES)
        target = self.directory / SLOT_FILES[slot]
        payload = self._encode(entry, seq)
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise CacheStoreError(
                f"could not create cache directory {self.directory}: {exc}"
            ) from exc

        tmp: Path | None = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                dir=self.directory, prefix=".announcement-", suffix=".tmp"
            )
            tmp = Path(tmp_name)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(payload)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp, target)
                tmp = None
            except BaseException:
                if tmp is not None:
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
                raise
        except OSError as exc:
            raise CacheStoreError(
                f"could not write announcement cache: {exc}"
            ) from exc

        # The rename already published a complete record.  A directory fsync
        # makes it power-loss durable; if the filesystem cannot do that we keep
        # the record rather than pretending the write failed.
        self._fsync_directory()
        self._seq = seq
        self._active_slot = slot

    def _encode(self, entry: CacheEntry, seq: int) -> bytes:
        record = {
            "version": RECORD_VERSION,
            "seq": seq,
            "body": base64.b64encode(entry.body).decode("ascii"),
            "body_sha256": hashlib.sha256(entry.body).hexdigest(),
            "etag": entry.etag,
            "content_type": entry.content_type,
            "checked_at": entry.checked_at,
            "saved_at": time.time(),
        }
        return json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )

    def _fsync_directory(self) -> None:
        try:
            fd = os.open(self.directory, os.O_RDONLY)
        except OSError as exc:
            logger.warning("could not fsync cache directory %s: %s", self.directory, exc)
            return
        try:
            os.fsync(fd)
        except OSError as exc:
            logger.warning("could not fsync cache directory %s: %s", self.directory, exc)
        finally:
            os.close(fd)
