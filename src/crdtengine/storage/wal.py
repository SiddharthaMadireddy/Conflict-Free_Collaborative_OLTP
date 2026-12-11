"""Crash-durable append-only Write-Ahead Log.

Format
------
Every record is CRC32-framed so torn writes and bit flips are detected:

    [payload_len u32 BE][crc32(payload) u32 BE][payload]

The payload is the versioned :meth:`Op.to_wire` encoding. A fixed magic header
(marked by :data:`WAL_MAGIC`) distinguishes files and enforces the version.
Recovery replays records until the first corrupted frame, raising
:class:`WalCorruptionError` for a checksum violation and ignoring clean trailing
space left by a partial tail write.
"""

from __future__ import annotations

import os
import struct
import threading
import zlib
from enum import Enum
from pathlib import Path

from crdtengine.errors import ProtocolError, StorageError, WalCorruptionError
from crdtengine.types.op import Op

WAL_MAGIC = b"CRDTWAL\x01"
MAGIC_LEN = len(WAL_MAGIC)
FRAME_HEADER_LEN = 8  # payload_len + crc32


class FlushStrategy(Enum):
    """Durability / latency trade-off for WAL appends."""

    SYNC = "sync"
    ASYNC_GROUP_COMMIT = "async_group_commit"


class Wal:
    """Append-only WAL with CRC32-protected frames and configurable flushing."""

    __slots__ = (
        "_path",
        "_strategy",
        "_lock",
        "_handle",
        "_appends_since_flush",
    )

    def __init__(
        self,
        path: str | os.PathLike[str],
        flush_strategy: FlushStrategy = FlushStrategy.SYNC,
    ) -> None:
        self._path = Path(path)
        self._strategy = flush_strategy
        self._lock = threading.RLock()
        self._appends_since_flush = 0
        if self._path.parent and not self._path.parent.exists():
            self._path.parent.mkdir(parents=True, exist_ok=True)

        fresh = (not self._path.exists()) or self._path.stat().st_size == 0
        self._handle = open(self._path, "ab", buffering=_BUFFER_SIZE)
        if fresh:
            self._handle.write(WAL_MAGIC)
            self._handle.flush()
            os.fsync(self._handle.fileno())

    def _require_open(self):
        if self._handle is None:
            raise StorageError("WAL is closed")
        return self._handle

    # -- properties ------------------------------------------------------

    @property
    def path(self) -> Path:
        return self._path

    @property
    def flush_strategy(self) -> FlushStrategy:
        return self._strategy

    # -- appends ---------------------------------------------------------

    def append_batch(self, ops: list[Op]) -> int:
        """Append *ops* durably per the configured flush strategy.

        Returns the number of bytes appended.
        """
        if not ops:
            return 0
        with self._lock:
            handle = self._require_open()
            payloads = [op.to_wire() for op in ops]
            written = 0
            for payload in payloads:
                handle.write(
                    struct.pack(">II", len(payload), zlib.crc32(payload))
                )
                handle.write(payload)
                written += FRAME_HEADER_LEN + len(payload)
            self._appends_since_flush += len(payloads)
            if self._strategy is FlushStrategy.SYNC:
                self.flush()
            elif self._appends_since_flush >= _GROUP_COMMIT_BATCH:
                self.flush()
            return written

    def flush(self) -> None:
        """Force buffered frames to durable storage (fsync)."""
        with self._lock:
            handle = self._require_open()
            handle.flush()
            os.fsync(handle.fileno())
            self._appends_since_flush = 0

    # -- recovery --------------------------------------------------------

    def read_all(self) -> list[Op]:
        """Replay every frame; raises on CRC corruption."""
        with self._lock:
            if self._handle is not None:
                self._handle.flush()
        recovered: list[Op] = []
        with open(self._path, "rb") as fp:
            header = fp.read(MAGIC_LEN)
            if header != WAL_MAGIC:
                raise WalCorruptionError(
                    f"bad magic header {header!r:}")
            record_index = 0
            while True:
                head = fp.read(FRAME_HEADER_LEN)
                if not head:
                    break
                if len(head) != FRAME_HEADER_LEN:
                    raise WalCorruptionError("truncated frame header", record_index)
                (payload_len, expected_crc) = struct.unpack(">II", head)
                payload = fp.read(payload_len)
                if len(payload) != payload_len:
                    raise WalCorruptionError("truncated frame payload", record_index)
                actual_crc = zlib.crc32(payload)
                if actual_crc != expected_crc:
                    raise WalCorruptionError(
                        f"crc mismatch (expected {expected_crc:08x}, "
                        f"got {actual_crc:08x})",
                        record_index,
                    )
                try:
                    recovered.append(Op.from_wire(payload))
                except (ProtocolError, ValueError, struct.error) as exc:
                    raise WalCorruptionError(str(exc), record_index) from exc
                record_index += 1
        return recovered

    def truncate(self) -> None:
        """Rebuild the log from scratch (used after compaction)."""
        with self._lock:
            handle = self._require_open()
            handle.seek(0)
            handle.truncate(0)
            handle.write(WAL_MAGIC)
            self.flush()

    # -- lifecycle -------------------------------------------------------

    def close(self) -> None:
        with self._lock:
            if self._handle:
                self._handle.flush()
                os.fsync(self._handle.fileno())
                self._handle.close()
                self._handle = None  # type: ignore[assignment]

    def __enter__(self) -> "Wal":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()


_BUFFER_SIZE = 1 << 20
_GROUP_COMMIT_BATCH = 64