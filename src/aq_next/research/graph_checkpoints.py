"""Adapt deprecated graph metadata to the upstream safe SQLite checkpointer."""
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from aq_next.persistence.profile_lease import ProfileLease


class CompatibleSqliteSaver(SqliteSaver):
    def __init__(self, conn, *, profile_lease: ProfileLease, database_path: str | Path):
        # Use upstream's built-in safe types, regardless of process environment.
        # No arbitrary module constructors, JSON imports or pickle fallback.
        serde = JsonPlusSerializer(pickle_fallback=False, allowed_json_modules=None,
                                   allowed_msgpack_modules=None)
        super().__init__(conn, serde=serde)
        self.jsonplus_serde = serde
        if type(profile_lease) is not ProfileLease:
            raise ValueError("GRAPH_PROFILE_LEASE_REQUIRED")
        profile_lease.assert_owner()
        self._profile_lease = profile_lease
        self._database_path = profile_lease.assert_store_path(database_path)

    def _assert_database_paths(self) -> None:
        self._profile_lease.assert_store_path(self._database_path)
        for suffix in ("-wal", "-shm", "-journal"):
            self._profile_lease.assert_store_path(str(self._database_path) + suffix)

    def setup(self) -> None:
        if self.is_setup:
            return
        with self._profile_lease.commit_operation(), self._profile_lease.sqlite_connection_scope():
            self._assert_database_paths()
            super().setup()

    @contextmanager
    def cursor(self, transaction: bool = True) -> Iterator[sqlite3.Cursor]:
        # SqliteSaver.cursor is the transaction owner; keep the exact profile
        # gate alive through the yielded body and commit/rollback/close.
        with self._profile_lease.commit_operation(), self._profile_lease.sqlite_connection_scope():
            self._assert_database_paths()
            with self.lock:
                self.setup()
                cur = self.conn.cursor()
                try:
                    yield cur
                except BaseException:
                    if transaction:
                        self.conn.rollback()
                    raise
                else:
                    if transaction:
                        self.conn.commit()
                finally:
                    cur.close()

    @classmethod
    @contextmanager
    def from_conn_string(cls, conn_string: str, *, profile_lease: ProfileLease):
        """Open a file-backed saver through an explicit original Lease."""
        with _leased_saver(conn_string, profile_lease=profile_lease, saver_type=cls) as saver:
            yield saver

    def put(self, config, checkpoint, metadata, new_versions):
        # LangGraph 0.4 writes messages into the deprecated metadata.writes.
        # Current SQLite metadata is plain JSON. Complete values/pending writes
        # remain in the upstream checkpoint/put_writes tables and serializer.
        # This field is diagnostic; it is not needed to resume a node.
        metadata = dict(metadata)
        if 'writes' in metadata:
            metadata.pop('writes')
            metadata['aq_legacy_metadata_writes_omitted'] = True
        return super().put(config, checkpoint, metadata, new_versions)


@contextmanager
def get_profile_checkpointer(
    data_dir: str | Path,
    ticker: str,
    *,
    profile_lease: ProfileLease,
):
    """Yield the vendored checkpoint saver while the original Lease is live."""
    if type(profile_lease) is not ProfileLease:
        raise ValueError("GRAPH_PROFILE_LEASE_REQUIRED")
    from tradingagents.dataflows.utils import safe_ticker_component

    safe = safe_ticker_component(ticker).upper()
    data_root = profile_lease.assert_store_path(data_dir)
    checkpoint_dir = data_root / "checkpoints"
    database_path = checkpoint_dir / f"{safe}.db"
    with _leased_saver(
        database_path, profile_lease=profile_lease, saver_type=CompatibleSqliteSaver
    ) as saver:
        yield saver


def profile_checkpoint_step(
    data_dir: str | Path,
    ticker: str,
    trade_date: str,
    signature: str = "",
    *,
    profile_lease: ProfileLease,
) -> int | None:
    """Read the existing profile checkpoint without the vendor's raw path helper."""
    if type(profile_lease) is not ProfileLease:
        raise ValueError("GRAPH_PROFILE_LEASE_REQUIRED")
    from tradingagents.dataflows.utils import safe_ticker_component
    from tradingagents.graph.checkpointer import thread_id

    data_root = profile_lease.assert_store_path(data_dir)
    safe = safe_ticker_component(ticker).upper()
    database_path = profile_lease.assert_store_path(
        data_root / "checkpoints" / f"{safe}.db"
    )
    with profile_lease.operation():
        profile_lease.assert_store_path(database_path)
        if not database_path.is_file():
            return None
        with _leased_saver(
            database_path,
            profile_lease=profile_lease,
            saver_type=CompatibleSqliteSaver,
        ) as saver:
            config = {
                "configurable": {
                    "thread_id": thread_id(ticker, str(trade_date), signature)
                }
            }
            checkpoint = saver.get_tuple(config)
            return None if checkpoint is None else checkpoint.metadata.get("step")


def clear_profile_checkpoint(
    data_dir: str | Path,
    ticker: str,
    trade_date: str,
    signature: str = "",
    *,
    profile_lease: ProfileLease,
) -> None:
    """Delete one completed thread through the original profile Lease."""
    if type(profile_lease) is not ProfileLease:
        raise ValueError("GRAPH_PROFILE_LEASE_REQUIRED")
    from tradingagents.dataflows.utils import safe_ticker_component
    from tradingagents.graph.checkpointer import thread_id

    data_root = profile_lease.assert_store_path(data_dir)
    safe = safe_ticker_component(ticker).upper()
    database_path = profile_lease.assert_store_path(
        data_root / "checkpoints" / f"{safe}.db"
    )
    with profile_lease.commit_operation(), profile_lease.sqlite_connection_scope():
        profile_lease.assert_store_path(database_path)
        if not database_path.is_file():
            return
        profile_lease.assert_store_path(database_path)
        conn = sqlite3.connect(
            database_path.resolve(strict=True).as_uri() + "?mode=rw",
            uri=True,
            timeout=5,
            isolation_level=None,
        )
        try:
            conn.execute("BEGIN IMMEDIATE")
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            checkpoint_tables = {"writes", "checkpoints"}
            if not tables.intersection(checkpoint_tables):
                # A completely absent checkpoint schema is an idempotent
                # no-op; there is no checkpoint state to clear.
                conn.commit()
                return
            if not checkpoint_tables.issubset(tables):
                raise RuntimeError("GRAPH_CHECKPOINT_SCHEMA_INCOMPLETE")
            tid = thread_id(ticker, str(trade_date), signature)
            for table in ("writes", "checkpoints"):
                conn.execute(
                    f"DELETE FROM {table} WHERE thread_id = ?", (tid,)
                )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()


@contextmanager
def _leased_saver(database_path, *, profile_lease: ProfileLease, saver_type):
    if type(profile_lease) is not ProfileLease:
        raise ValueError("GRAPH_PROFILE_LEASE_REQUIRED")
    database_path = profile_lease.assert_store_path(database_path)
    parent = database_path.parent
    with profile_lease.operation():
        conn = None
        saver = None
        try:
            with profile_lease.commit_operation():
                with profile_lease.sqlite_connection_scope():
                    profile_lease.assert_store_path(parent)
                    parent.mkdir(parents=True, exist_ok=True)
                    profile_lease.assert_store_path(parent)
                    profile_lease.assert_store_path(database_path)
                    for suffix in ("-wal", "-shm", "-journal"):
                        profile_lease.assert_store_path(str(database_path) + suffix)
                    conn = sqlite3.connect(str(database_path), check_same_thread=False)
                    saver = saver_type(
                        conn, profile_lease=profile_lease, database_path=database_path
                    )
                    saver.setup()
        except BaseException:
            if conn is not None:
                # Constructor/setup failure must not leak the shared connection
                # or leave the parent operation before SQLite close completes.
                with profile_lease.commit_operation(), profile_lease.sqlite_connection_scope():
                    conn.close()
            raise
        try:
            yield saver
        finally:
            with profile_lease.commit_operation():
                with profile_lease.sqlite_connection_scope():
                    try:
                        saver._assert_database_paths()
                    finally:
                        conn.close()
