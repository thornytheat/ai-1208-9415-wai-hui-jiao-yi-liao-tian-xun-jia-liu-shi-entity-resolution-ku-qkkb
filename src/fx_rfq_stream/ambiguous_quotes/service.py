from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import hashlib
import threading

from fx_rfq_stream.desk_blotter.contracts import SpecVersionSnapshot

from .contracts import (
    DeskQuarantineStats,
    QuarantineConfig,
    QuarantineErrorCode,
    QuarantineRecord,
    VersionInvalidationEvent,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class AmbiguousQuoteStore:
    """Bounded quarantine and resync store for malformed or ambiguous FX chat quotes.

    Isolates rejected turns per desk, tracks error categories, enforces bounded
    ring memory retention, and records resync anchors and version invalidations
    so malformed chatter never corrupts subsequent valid RFQ turns.
    """

    def __init__(self, config: QuarantineConfig | None = None) -> None:
        self._config = config or QuarantineConfig()
        self._records: dict[str, deque[QuarantineRecord]] = {}
        self._stats: dict[str, DeskQuarantineStats] = {}
        self._awaiting_recovery: dict[str, bool] = {}
        self._invalidations: list[VersionInvalidationEvent] = []
        self._min_accepted_version: dict[str, int] = {}
        self._lock = threading.RLock()

    def _ensure_desk(self, desk_id: str) -> tuple[deque[QuarantineRecord], DeskQuarantineStats]:
        ring = self._records.get(desk_id)
        if ring is None:
            ring = deque()
            self._records[desk_id] = ring
        stats = self._stats.get(desk_id)
        if stats is None:
            stats = DeskQuarantineStats(desk_id=desk_id)
            self._stats[desk_id] = stats
        return ring, stats

    def _deterministic_record_id(
        self,
        desk_id: str,
        turn_seq: int,
        error_code: QuarantineErrorCode,
        byte_offset: int,
    ) -> str:
        payload = f"{desk_id}:{turn_seq}:{error_code.value}:{byte_offset}".encode("utf-8")
        digest = hashlib.sha256(payload).hexdigest()[:16].upper()
        return f"QRN-{digest}"

    def quarantine(
        self,
        *,
        desk_id: str,
        turn_seq: int,
        error_code: QuarantineErrorCode,
        reason: str,
        raw_excerpt: str,
        byte_offset: int,
        spec_version: int,
        resync_anchor: int,
    ) -> QuarantineRecord:
        trimmed_excerpt = raw_excerpt.strip()[: self._config.max_excerpt_chars]
        record = QuarantineRecord(
            record_id=self._deterministic_record_id(desk_id, turn_seq, error_code, byte_offset),
            desk_id=desk_id,
            turn_seq=turn_seq,
            error_code=error_code,
            reason=reason,
            raw_excerpt=trimmed_excerpt,
            byte_offset=byte_offset,
            spec_version=spec_version,
            resync_anchor=resync_anchor,
            created_at=_utc_now(),
        )
        with self._lock:
            ring, stats = self._ensure_desk(desk_id)
            while len(ring) >= self._config.max_records_per_desk:
                ring.popleft()
                stats.evicted_records += 1
            ring.append(record)
            stats.total_quarantined += 1
            stats.retained_records = len(ring)
            stats.last_resync_anchor = max(stats.last_resync_anchor, resync_anchor)
            code_key = error_code.value
            stats.counts_by_code[code_key] = stats.counts_by_code.get(code_key, 0) + 1
            self._awaiting_recovery[desk_id] = True
            return record

    def note_valid_turn_resync(self, desk_id: str, byte_offset: int) -> bool:
        """Marks clean recovery on the next valid turn after a quarantined quote."""
        with self._lock:
            _, stats = self._ensure_desk(desk_id)
            if self._awaiting_recovery.get(desk_id, False):
                self._awaiting_recovery[desk_id] = False
                stats.resync_recoveries += 1
                stats.last_resync_anchor = max(stats.last_resync_anchor, byte_offset)
                return True
            return False

    def propagate_spec_version(
        self,
        desk_id: str,
        previous_version: int,
        snapshot: SpecVersionSnapshot,
    ) -> VersionInvalidationEvent:
        """Records a version fence so quotes stamped with superseded specs are blocked."""
        halted = tuple(sorted(p for p, spec in snapshot.specs.items() if spec.halted))
        event = VersionInvalidationEvent(
            desk_id=desk_id,
            previous_version=previous_version,
            active_version=snapshot.version,
            halted_pairs=halted,
            recorded_at=_utc_now(),
        )
        with self._lock:
            self._min_accepted_version[desk_id] = max(
                self._min_accepted_version.get(desk_id, 1),
                snapshot.version,
            )
            self._invalidations.append(event)
            if len(self._invalidations) > 256:
                self._invalidations = self._invalidations[-256:]
            return event

    def min_version_for_desk(self, desk_id: str) -> int:
        with self._lock:
            return self._min_accepted_version.get(desk_id, 1)

    def list_records(
        self,
        desk_id: str,
        error_code: QuarantineErrorCode | None = None,
        limit: int = 100,
    ) -> list[QuarantineRecord]:
        with self._lock:
            ring = self._records.get(desk_id)
            if not ring:
                return []
            items = list(ring)
            if error_code is not None:
                items = [r for r in items if r.error_code == error_code]
            return items[-limit:] if limit > 0 else []

    def get_stats(self, desk_id: str) -> DeskQuarantineStats:
        with self._lock:
            ring, stats = self._ensure_desk(desk_id)
            return DeskQuarantineStats(
                desk_id=stats.desk_id,
                total_quarantined=stats.total_quarantined,
                retained_records=len(ring),
                evicted_records=stats.evicted_records,
                resync_recoveries=stats.resync_recoveries,
                last_resync_anchor=stats.last_resync_anchor,
                counts_by_code=dict(stats.counts_by_code),
            )

    def list_invalidations(self, desk_id: str | None = None) -> list[VersionInvalidationEvent]:
        with self._lock:
            if desk_id is None:
                return list(self._invalidations)
            return [ev for ev in self._invalidations if ev.desk_id == desk_id]

    def total_quarantined_all_desks(self) -> int:
        with self._lock:
            return sum(s.total_quarantined for s in self._stats.values())
