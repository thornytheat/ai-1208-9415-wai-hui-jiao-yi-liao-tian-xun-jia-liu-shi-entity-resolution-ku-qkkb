from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import threading
import uuid

from .contracts import (
    BlotterError,
    CommittedRfq,
    DeskCheckpoint,
    DeskRecord,
    OptimisticLockError,
    PairSpec,
    QuarantineAuditEntry,
    SpecVersionSnapshot,
)

DEFAULT_PAIR_SPECS: tuple[PairSpec, ...] = (
    PairSpec(
        pair="EUR/USD",
        base_ccy="EUR",
        quote_ccy="USD",
        min_notional=Decimal("10000"),
        max_notional=Decimal("50000000"),
        allowed_tenors=("ON", "TN", "SN", "TOM", "SPOT", "1W", "2W", "1M", "3M", "6M", "1Y"),
        halted=False,
    ),
    PairSpec(
        pair="USD/CNH",
        base_ccy="USD",
        quote_ccy="CNH",
        min_notional=Decimal("50000"),
        max_notional=Decimal("30000000"),
        allowed_tenors=("TOM", "SPOT", "1W", "1M", "3M", "6M", "1Y"),
        halted=False,
    ),
    PairSpec(
        pair="GBP/JPY",
        base_ccy="GBP",
        quote_ccy="JPY",
        min_notional=Decimal("10000"),
        max_notional=Decimal("25000000"),
        allowed_tenors=("SPOT", "1W", "1M", "3M", "6M"),
        halted=False,
    ),
    PairSpec(
        pair="USD/JPY",
        base_ccy="USD",
        quote_ccy="JPY",
        min_notional=Decimal("10000"),
        max_notional=Decimal("50000000"),
        allowed_tenors=("ON", "TN", "SPOT", "1W", "1M", "3M", "6M", "1Y"),
        halted=False,
    ),
    PairSpec(
        pair="AUD/USD",
        base_ccy="AUD",
        quote_ccy="USD",
        min_notional=Decimal("10000"),
        max_notional=Decimal("20000000"),
        allowed_tenors=("SPOT", "1W", "1M", "3M"),
        halted=False,
    ),
    PairSpec(
        pair="EUR/GBP",
        base_ccy="EUR",
        quote_ccy="GBP",
        min_notional=Decimal("10000"),
        max_notional=Decimal("25000000"),
        allowed_tenors=("SPOT", "1W", "1M", "3M"),
        halted=False,
    ),
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class DeskBlotterRepository:
    """SQLite WAL repository for pair-spec versions, desks, idempotent RFQs, and checkpoints."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self._db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()
        self._seed_default_specs_if_empty()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")
            cur.execute("PRAGMA busy_timeout=5000;")
            cur.execute("PRAGMA foreign_keys=ON;")
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS spec_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    active_version INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS pair_spec_versions (
                    version INTEGER NOT NULL,
                    pair TEXT NOT NULL,
                    base_ccy TEXT NOT NULL,
                    quote_ccy TEXT NOT NULL,
                    min_notional TEXT NOT NULL,
                    max_notional TEXT NOT NULL,
                    allowed_tenors_json TEXT NOT NULL,
                    halted INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (version, pair)
                );

                CREATE TABLE IF NOT EXISTS desks (
                    desk_id TEXT PRIMARY KEY,
                    desk_name TEXT NOT NULL,
                    active_spec_version INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS rfq_blotter (
                    idempotency_key TEXT PRIMARY KEY,
                    rfq_id TEXT NOT NULL,
                    desk_id TEXT NOT NULL,
                    turn_seq INTEGER NOT NULL,
                    ref_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    side TEXT NOT NULL,
                    pair TEXT NOT NULL,
                    base_ccy TEXT NOT NULL,
                    quote_ccy TEXT NOT NULL,
                    notional_decimal TEXT NOT NULL,
                    tenor TEXT NOT NULL,
                    spec_version INTEGER NOT NULL,
                    byte_start INTEGER NOT NULL,
                    byte_end INTEGER NOT NULL,
                    remarks TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (desk_id) REFERENCES desks(desk_id)
                );

                CREATE INDEX IF NOT EXISTS idx_rfq_desk_turn
                    ON rfq_blotter (desk_id, turn_seq);

                CREATE TABLE IF NOT EXISTS desk_checkpoints (
                    desk_id TEXT PRIMARY KEY,
                    byte_offset INTEGER NOT NULL,
                    char_offset INTEGER NOT NULL,
                    turn_seq INTEGER NOT NULL,
                    spec_version INTEGER NOT NULL,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (desk_id) REFERENCES desks(desk_id)
                );

                CREATE TABLE IF NOT EXISTS quarantine_log (
                    record_id TEXT PRIMARY KEY,
                    desk_id TEXT NOT NULL,
                    turn_seq INTEGER NOT NULL,
                    error_code TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    raw_excerpt TEXT NOT NULL,
                    byte_offset INTEGER NOT NULL,
                    spec_version INTEGER NOT NULL,
                    resync_anchor INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_quarantine_desk_turn
                    ON quarantine_log (desk_id, turn_seq);
                """
            )
            self._conn.commit()

    def _seed_default_specs_if_empty(self) -> None:
        with self._lock:
            row = self._conn.execute("SELECT active_version FROM spec_meta WHERE id = 1").fetchone()
            if row is not None:
                return
            now = _utc_now()
            self._conn.execute(
                "INSERT INTO spec_meta (id, active_version, revision, updated_at) VALUES (1, 1, 1, ?)",
                (now,),
            )
            for spec in DEFAULT_PAIR_SPECS:
                self._conn.execute(
                    """
                    INSERT INTO pair_spec_versions
                    (version, pair, base_ccy, quote_ccy, min_notional, max_notional,
                     allowed_tenors_json, halted, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        1,
                        spec.pair,
                        spec.base_ccy,
                        spec.quote_ccy,
                        str(spec.min_notional),
                        str(spec.max_notional),
                        json.dumps(list(spec.allowed_tenors)),
                        1 if spec.halted else 0,
                        now,
                    ),
                )
            self._conn.commit()

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def get_active_spec_snapshot(self) -> SpecVersionSnapshot:
        with self._lock:
            meta = self._conn.execute(
                "SELECT active_version, revision, updated_at FROM spec_meta WHERE id = 1"
            ).fetchone()
            if meta is None:
                raise BlotterError("SPEC_META_MISSING", "pair spec metadata is missing")
            version = int(meta["active_version"])
            rows = self._conn.execute(
                """
                SELECT pair, base_ccy, quote_ccy, min_notional, max_notional,
                       allowed_tenors_json, halted
                FROM pair_spec_versions
                WHERE version = ?
                """,
                (version,),
            ).fetchall()
            specs: dict[str, PairSpec] = {}
            for r in rows:
                specs[str(r["pair"])] = PairSpec(
                    pair=str(r["pair"]),
                    base_ccy=str(r["base_ccy"]),
                    quote_ccy=str(r["quote_ccy"]),
                    min_notional=Decimal(str(r["min_notional"])),
                    max_notional=Decimal(str(r["max_notional"])),
                    allowed_tenors=tuple(json.loads(str(r["allowed_tenors_json"]))),
                    halted=bool(r["halted"]),
                )
            return SpecVersionSnapshot(
                version=version,
                revision=int(meta["revision"]),
                updated_at=str(meta["updated_at"]),
                specs=specs,
            )

    def publish_pair_spec_update(
        self,
        updates: list[PairSpec],
        expected_revision: int,
        sync_desks: bool = False,
    ) -> SpecVersionSnapshot:
        if not updates:
            raise BlotterError("EMPTY_SPEC_UPDATE", "at least one PairSpec update is required")
        with self._lock:
            current = self.get_active_spec_snapshot()
            if current.revision != expected_revision:
                raise OptimisticLockError(expected_revision, current.revision, "pair_spec_versions")

            merged = dict(current.specs)
            for item in updates:
                pair_key = item.pair.upper()
                if "/" not in pair_key or len(pair_key) != 7:
                    raise BlotterError("INVALID_PAIR_SPEC", f"invalid pair format: {item.pair}")
                if item.min_notional <= Decimal("0") or item.max_notional < item.min_notional:
                    raise BlotterError(
                        "INVALID_NOTIONAL_BOUNDS",
                        f"invalid notional bounds for {pair_key}",
                    )
                base_ccy, quote_ccy = pair_key.split("/")
                merged[pair_key] = PairSpec(
                    pair=pair_key,
                    base_ccy=base_ccy,
                    quote_ccy=quote_ccy,
                    min_notional=item.min_notional,
                    max_notional=item.max_notional,
                    allowed_tenors=tuple(t.upper() for t in item.allowed_tenors),
                    halted=item.halted,
                )

            next_version = current.version + 1
            next_revision = current.revision + 1
            now = _utc_now()
            cur = self._conn.execute(
                """
                UPDATE spec_meta
                SET active_version = ?, revision = ?, updated_at = ?
                WHERE id = 1 AND revision = ?
                """,
                (next_version, next_revision, now, expected_revision),
            )
            if cur.rowcount != 1:
                self._conn.rollback()
                raise OptimisticLockError(expected_revision, current.revision, "pair_spec_versions")

            for spec in merged.values():
                self._conn.execute(
                    """
                    INSERT INTO pair_spec_versions
                    (version, pair, base_ccy, quote_ccy, min_notional, max_notional,
                     allowed_tenors_json, halted, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        next_version,
                        spec.pair,
                        spec.base_ccy,
                        spec.quote_ccy,
                        str(spec.min_notional),
                        str(spec.max_notional),
                        json.dumps(list(spec.allowed_tenors)),
                        1 if spec.halted else 0,
                        now,
                    ),
                )
            if sync_desks:
                self._conn.execute(
                    "UPDATE desks SET active_spec_version = ?, revision = revision + 1",
                    (next_version,),
                )
            self._conn.commit()
            return SpecVersionSnapshot(
                version=next_version,
                revision=next_revision,
                updated_at=now,
                specs=merged,
            )

    def create_or_get_desk(self, desk_id: str, desk_name: str = "") -> DeskRecord:
        clean_id = desk_id.strip()
        if not clean_id:
            raise BlotterError("INVALID_DESK_ID", "desk_id must be non-empty")
        with self._lock:
            existing = self._conn.execute(
                "SELECT * FROM desks WHERE desk_id = ?", (clean_id,)
            ).fetchone()
            if existing is not None:
                return DeskRecord(
                    desk_id=str(existing["desk_id"]),
                    desk_name=str(existing["desk_name"]),
                    active_spec_version=int(existing["active_spec_version"]),
                    status=str(existing["status"]),
                    revision=int(existing["revision"]),
                    created_at=str(existing["created_at"]),
                )
            snap = self.get_active_spec_snapshot()
            now = _utc_now()
            resolved_name = desk_name.strip() or clean_id
            self._conn.execute(
                """
                INSERT INTO desks (desk_id, desk_name, active_spec_version, status, revision, created_at)
                VALUES (?, ?, ?, 'ACTIVE', 1, ?)
                """,
                (clean_id, resolved_name, snap.version, now),
            )
            self._conn.execute(
                """
                INSERT INTO desk_checkpoints (desk_id, byte_offset, char_offset, turn_seq, spec_version, updated_at)
                VALUES (?, 0, 0, 0, ?, ?)
                """,
                (clean_id, snap.version, now),
            )
            self._conn.commit()
            return DeskRecord(
                desk_id=clean_id,
                desk_name=resolved_name,
                active_spec_version=snap.version,
                status="ACTIVE",
                revision=1,
                created_at=now,
            )

    def get_desk(self, desk_id: str) -> DeskRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM desks WHERE desk_id = ?", (desk_id,)
            ).fetchone()
            if row is None:
                return None
            return DeskRecord(
                desk_id=str(row["desk_id"]),
                desk_name=str(row["desk_name"]),
                active_spec_version=int(row["active_spec_version"]),
                status=str(row["status"]),
                revision=int(row["revision"]),
                created_at=str(row["created_at"]),
            )

    def update_desk_spec_version(
        self,
        desk_id: str,
        target_version: int,
        expected_revision: int,
    ) -> DeskRecord:
        with self._lock:
            desk = self.get_desk(desk_id)
            if desk is None:
                raise BlotterError("DESK_NOT_FOUND", f"desk '{desk_id}' not found")
            if desk.revision != expected_revision:
                raise OptimisticLockError(expected_revision, desk.revision, f"desk:{desk_id}")
            cur = self._conn.execute(
                """
                UPDATE desks
                SET active_spec_version = ?, revision = revision + 1
                WHERE desk_id = ? AND revision = ?
                """,
                (target_version, desk_id, expected_revision),
            )
            if cur.rowcount != 1:
                self._conn.rollback()
                raise OptimisticLockError(expected_revision, desk.revision, f"desk:{desk_id}")
            self._conn.commit()
            updated = self.get_desk(desk_id)
            assert updated is not None
            return updated

    def commit_rfq(
        self,
        *,
        idempotency_key: str,
        desk_id: str,
        turn_seq: int,
        ref_id: str,
        action: str,
        side: str,
        pair: str,
        base_ccy: str,
        quote_ccy: str,
        notional: Decimal,
        tenor: str,
        spec_version: int,
        byte_start: int,
        byte_end: int,
        remarks: str,
    ) -> tuple[CommittedRfq, bool]:
        with self._lock:
            existing = self._conn.execute(
                "SELECT * FROM rfq_blotter WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if existing is not None:
                return self._row_to_rfq(existing), False

            rfq_id = f"RFQ-{uuid.uuid4().hex[:12].upper()}"
            now = _utc_now()
            self._conn.execute(
                """
                INSERT INTO rfq_blotter (
                    idempotency_key, rfq_id, desk_id, turn_seq, ref_id, action, side,
                    pair, base_ccy, quote_ccy, notional_decimal, tenor, spec_version,
                    byte_start, byte_end, remarks, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    idempotency_key,
                    rfq_id,
                    desk_id,
                    turn_seq,
                    ref_id,
                    action,
                    side,
                    pair,
                    base_ccy,
                    quote_ccy,
                    str(notional),
                    tenor,
                    spec_version,
                    byte_start,
                    byte_end,
                    remarks,
                    now,
                ),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM rfq_blotter WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            assert row is not None
            return self._row_to_rfq(row), True

    def list_rfqs(self, desk_id: str, limit: int = 200) -> list[CommittedRfq]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM rfq_blotter
                WHERE desk_id = ?
                ORDER BY turn_seq ASC, created_at ASC
                LIMIT ?
                """,
                (desk_id, limit),
            ).fetchall()
            return [self._row_to_rfq(r) for r in rows]

    def save_checkpoint(
        self,
        desk_id: str,
        byte_offset: int,
        char_offset: int,
        turn_seq: int,
        spec_version: int,
    ) -> DeskCheckpoint:
        with self._lock:
            now = _utc_now()
            self._conn.execute(
                """
                INSERT INTO desk_checkpoints (desk_id, byte_offset, char_offset, turn_seq, spec_version, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(desk_id) DO UPDATE SET
                    byte_offset = excluded.byte_offset,
                    char_offset = excluded.char_offset,
                    turn_seq = excluded.turn_seq,
                    spec_version = excluded.spec_version,
                    updated_at = excluded.updated_at
                """,
                (desk_id, byte_offset, char_offset, turn_seq, spec_version, now),
            )
            self._conn.commit()
            return DeskCheckpoint(
                desk_id=desk_id,
                byte_offset=byte_offset,
                char_offset=char_offset,
                turn_seq=turn_seq,
                spec_version=spec_version,
                updated_at=now,
            )

    def get_checkpoint(self, desk_id: str) -> DeskCheckpoint | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM desk_checkpoints WHERE desk_id = ?",
                (desk_id,),
            ).fetchone()
            if row is None:
                return None
            return DeskCheckpoint(
                desk_id=str(row["desk_id"]),
                byte_offset=int(row["byte_offset"]),
                char_offset=int(row["char_offset"]),
                turn_seq=int(row["turn_seq"]),
                spec_version=int(row["spec_version"]),
                updated_at=str(row["updated_at"]),
            )

    def append_quarantine_audit(self, entry: QuarantineAuditEntry) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO quarantine_log (
                    record_id, desk_id, turn_seq, error_code, reason,
                    raw_excerpt, byte_offset, spec_version, resync_anchor, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    entry.record_id,
                    entry.desk_id,
                    entry.turn_seq,
                    entry.error_code,
                    entry.reason,
                    entry.raw_excerpt,
                    entry.byte_offset,
                    entry.spec_version,
                    entry.resync_anchor,
                    entry.created_at,
                ),
            )
            self._conn.commit()

    def list_quarantine_audit(self, desk_id: str, limit: int = 200) -> list[QuarantineAuditEntry]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM quarantine_log
                WHERE desk_id = ?
                ORDER BY turn_seq ASC, created_at ASC
                LIMIT ?
                """,
                (desk_id, limit),
            ).fetchall()
            return [
                QuarantineAuditEntry(
                    record_id=str(r["record_id"]),
                    desk_id=str(r["desk_id"]),
                    turn_seq=int(r["turn_seq"]),
                    error_code=str(r["error_code"]),
                    reason=str(r["reason"]),
                    raw_excerpt=str(r["raw_excerpt"]),
                    byte_offset=int(r["byte_offset"]),
                    spec_version=int(r["spec_version"]),
                    resync_anchor=int(r["resync_anchor"]),
                    created_at=str(r["created_at"]),
                )
                for r in rows
            ]

    @staticmethod
    def _row_to_rfq(row: sqlite3.Row) -> CommittedRfq:
        return CommittedRfq(
            idempotency_key=str(row["idempotency_key"]),
            rfq_id=str(row["rfq_id"]),
            desk_id=str(row["desk_id"]),
            turn_seq=int(row["turn_seq"]),
            ref_id=str(row["ref_id"]),
            action=str(row["action"]),
            side=str(row["side"]),
            pair=str(row["pair"]),
            base_ccy=str(row["base_ccy"]),
            quote_ccy=str(row["quote_ccy"]),
            notional=Decimal(str(row["notional_decimal"])),
            tenor=str(row["tenor"]),
            spec_version=int(row["spec_version"]),
            byte_start=int(row["byte_start"]),
            byte_end=int(row["byte_end"]),
            remarks=str(row["remarks"]),
            created_at=str(row["created_at"]),
        )
