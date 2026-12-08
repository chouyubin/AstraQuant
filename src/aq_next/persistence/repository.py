from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, is_dataclass
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

from aq_next.contracts import now_iso
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.secret_store import atomic_write


def encode(value: Any) -> Any:
    # JSON used by the browser should display financial values directly; the
    # domain still uses Decimal internally for arithmetic and validation.
    if isinstance(value, Decimal): return str(value)
    if hasattr(value, "value") and isinstance(value.value, str): return value.value
    if is_dataclass(value): return {k: encode(v) for k, v in asdict(value).items()}
    # ``Mapping`` rather than ``dict``: several trusted application methods
    # return a ``MappingProxyType`` so callers cannot mutate their result, and
    # json.dumps cannot serialize one.  Matching the abstract type keeps those
    # read-only returns while making them encodable.
    if isinstance(value, Mapping): return {str(k): encode(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)): return [encode(v) for v in value]
    return value


class JsonRepository:
    def __init__(self, root: str | Path, *, profile_lease: ProfileLease):
        if type(profile_lease) is not ProfileLease:
            raise ProfileLeaseError("PROFILE_LEASE_REQUIRED", "JSON repository requires the original profile lease")
        profile_lease.assert_owner()
        self.root = Path(root).expanduser().absolute().resolve()
        if self.root != profile_lease.profile_root.resolve():
            raise ProfileLeaseError("PROFILE_LEASE_MISMATCH", "JSON repository root does not match its lease")
        self._profile_lease = profile_lease
        self.history_path = profile_lease.assert_store_path(self.root / "history.jsonl")
        self.latest_path = profile_lease.assert_store_path(self.root / "latest.json")

    def save_run(self, record: dict[str, Any]) -> None:
        payload = {"saved_at": now_iso(), **encode(record)}
        encoded_line = (json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        with self._profile_lease.commit_operation():
            history_path = self._profile_lease.assert_store_path(self.history_path)
            latest_path = self._profile_lease.assert_store_path(self.latest_path)
            with history_path.open("ab") as stream:
                stream.write(encoded_line)
                stream.flush()
            atomic_write(
                latest_path,
                json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
                profile_lease=self._profile_lease,
            )

    def latest(self) -> dict[str, Any] | None:
        with self._profile_lease.operation():
            path = self._profile_lease.assert_store_path(self.latest_path)
            return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None

    def history(self) -> list[dict[str, Any]]:
        with self._profile_lease.operation():
            path = self._profile_lease.assert_store_path(self.history_path)
            if not path.is_file():
                return []
            return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
