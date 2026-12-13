"""Bitcask/LSM-inspired Append-Only WAL Storage Engine with crash recovery and compaction."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


class WALStore:
    """Sequential append-only log + in-memory O(1) offset index (keydir)."""

    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.wal_path = self.data_dir / "wal.log"
        # key -> (byte_offset, byte_len)
        self.keydir: dict[str, tuple[int, int]] = {}
        self.total_records_written = 0
        self._recover()

    def _recover(self) -> None:
        self.keydir.clear()
        if not self.wal_path.exists():
            self.wal_path.touch()
            return
        with self.wal_path.open("rb") as f:
            while True:
                offset = f.tell()
                line = f.readline()
                if not line:
                    break
                rec = json.loads(line.decode("utf-8"))
                if rec.get("tombstone"):
                    self.keydir.pop(rec["k"], None)
                else:
                    self.keydir[rec["k"]] = (offset, len(line))

    def put(self, key: str, value: Any) -> None:
        self._append({"k": key, "v": value, "tombstone": False}, key)

    def delete(self, key: str) -> None:
        self._append({"k": key, "v": None, "tombstone": True}, key, is_delete=True)

    def _append(self, record: dict[str, Any], key: str, is_delete: bool = False) -> None:
        payload = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
        with self.wal_path.open("ab") as f:
            offset = f.tell()
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        self.total_records_written += 1
        if is_delete:
            self.keydir.pop(key, None)
        else:
            self.keydir[key] = (offset, len(payload))

    def get(self, key: str) -> Any | None:
        loc = self.keydir.get(key)
        if loc is None:
            return None
        offset, length = loc
        with self.wal_path.open("rb") as f:
            f.seek(offset)
            raw = f.read(length)
        return json.loads(raw.decode("utf-8"))["v"]

    def file_size_bytes(self) -> int:
        return self.wal_path.stat().st_size if self.wal_path.exists() else 0

    def compact(self) -> tuple[int, int]:
        """Rewrite only live keys to a fresh segment and swap atomically."""
        before = self.file_size_bytes()
        tmp_path = self.data_dir / "wal.compacted.tmp"
        new_keydir: dict[str, tuple[int, int]] = {}
        with tmp_path.open("wb") as out:
            for key in list(self.keydir.keys()):
                val = self.get(key)
                line = (json.dumps({"k": key, "v": val, "tombstone": False}, separators=(",", ":")) + "\n").encode(
                    "utf-8"
                )
                offset = out.tell()
                out.write(line)
                new_keydir[key] = (offset, len(line))
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp_path, self.wal_path)
        self.keydir = new_keydir
        return before, self.file_size_bytes()
