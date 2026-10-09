"""The run log (list §5 guard 4): ``<root>/f73-live-<RUN_ID>/``.

Every request body as sent and every raw answer as received, byte for byte, one
file each (``<tag><seq>-<step>-<doc>.req.json`` / ``.ans.json``); one line per
call in ``calls.jsonl`` (status, version header, cost, outcome); one line per
step, check, binding, refusal and abort in ``events.jsonl``. The token never
reaches this module: it travels in the transport's session header only
(``transport.py:96-101``), and nothing here sees a header but the answer's.
Each file is written whole and closed at once, so a run that dies leaves a
readable log for ``cleanup --run-id``.
"""
from __future__ import annotations

import json
import os
import re
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

DEFAULT_ROOT = Path.home() / ".claude" / "racoon-bus" / "msg"
_SAFE = re.compile(r"[^A-Za-z0-9._-]+")


def run_dir(root: Path, run_id: str) -> Path:
    return Path(root) / f"f73-live-{run_id}"


def _utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class RunLog:
    """``tag`` is ``R`` for the run, ``C<n>`` for the n-th clean-up of that RUN_ID."""

    def __init__(self, root: Path, run_id: str, *, fresh: bool, tag: Optional[str] = None) -> None:
        self.dir = run_dir(root, run_id)
        self._lock = threading.Lock()
        if fresh:
            self.dir.mkdir(parents=True, exist_ok=False, mode=0o700)  # a second run in the same minute refuses
        else:
            self.dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.tag = tag or ("R" if fresh else self._next_cleanup_tag())

    def _next_cleanup_tag(self) -> str:
        n = 0
        for p in self.dir.iterdir():
            m = re.match(r"C(\d+)-", p.name)
            if m:
                n = max(n, int(m.group(1)))
        return f"C{n + 1}"

    def name(self, seq: int, step: str, doc: str, kind: str) -> str:
        sep = "-" if self.tag.startswith("C") else ""
        return f"{self.tag}{sep}{seq:03d}-{_SAFE.sub('_', step)}-{_SAFE.sub('_', doc)}.{kind}.json"

    def write_bytes(self, name: str, data: bytes) -> str:
        path = self.dir / name
        with self._lock:
            with open(path, "wb") as fh:
                fh.write(data)
        return name

    def write_text(self, name: str, text: str) -> str:
        return self.write_bytes(name, text.encode("utf-8"))

    def write_json(self, name: str, obj: Any) -> str:
        return self.write_text(name, json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n")

    def _append(self, name: str, obj: Dict[str, Any]) -> None:
        line = json.dumps(obj, ensure_ascii=False, default=str, separators=(",", ":")) + "\n"
        with self._lock:
            with open(self.dir / name, "a", encoding="utf-8") as fh:
                fh.write(line)
                fh.flush()
                os.fsync(fh.fileno())

    def event(self, kind: str, **fields: Any) -> None:
        self._append("events.jsonl", {"ts": _utc(), "tag": self.tag, "kind": kind, **fields})

    def call(self, record: Dict[str, Any]) -> None:
        self._append("calls.jsonl", {"ts": _utc(), "tag": self.tag, **record})
