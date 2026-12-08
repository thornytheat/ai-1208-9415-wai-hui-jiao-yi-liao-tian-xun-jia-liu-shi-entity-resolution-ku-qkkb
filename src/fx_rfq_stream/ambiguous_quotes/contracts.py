from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from fx_rfq_stream.desk_blotter.contracts import QuarantineAuditEntry


class QuarantineErrorCode(str, Enum):
    MALFORMED_THOUSANDS_GROUPING = "MALFORMED_THOUSANDS_GROUPING"
    AMBIGUOUS_TWO_WAY = "AMBIGUOUS_TWO_WAY"
    INVERTED_PAIR = "INVERTED_PAIR"
    UNKNOWN_PAIR = "UNKNOWN_PAIR"
    CURRENCY_PREFIX_MISMATCH = "CURRENCY_PREFIX_MISMATCH"
    UNSUPPORTED_TENOR = "UNSUPPORTED_TENOR"
    NOTIONAL_LIMIT_EXCEEDED = "NOTIONAL_LIMIT_EXCEEDED"
    NOTIONAL_BELOW_MIN = "NOTIONAL_BELOW_MIN"
    TRUNCATED_EOF_INTENT = "TRUNCATED_EOF_INTENT"
    INCOMPLETE_INTENT = "INCOMPLETE_INTENT"
    TURN_LIMIT_EXCEEDED = "TURN_LIMIT_EXCEEDED"
    STALE_SPEC_VERSION = "STALE_SPEC_VERSION"
    PAIR_HALTED = "PAIR_HALTED"
    UTF8_DECODE_ERROR = "UTF8_DECODE_ERROR"


@dataclass(frozen=True)
class QuarantineConfig:
    max_records_per_desk: int = 512
    max_excerpt_chars: int = 240


@dataclass(frozen=True)
class QuarantineRecord:
    record_id: str
    desk_id: str
    turn_seq: int
    error_code: QuarantineErrorCode
    reason: str
    raw_excerpt: str
    byte_offset: int
    spec_version: int
    resync_anchor: int
    created_at: str

    def to_audit_entry(self) -> QuarantineAuditEntry:
        return QuarantineAuditEntry(
            record_id=self.record_id,
            desk_id=self.desk_id,
            turn_seq=self.turn_seq,
            error_code=self.error_code.value,
            reason=self.reason,
            raw_excerpt=self.raw_excerpt,
            byte_offset=self.byte_offset,
            spec_version=self.spec_version,
            resync_anchor=self.resync_anchor,
            created_at=self.created_at,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "record_id": self.record_id,
            "desk_id": self.desk_id,
            "turn_seq": self.turn_seq,
            "error_code": self.error_code.value,
            "reason": self.reason,
            "raw_excerpt": self.raw_excerpt,
            "byte_offset": self.byte_offset,
            "spec_version": self.spec_version,
            "resync_anchor": self.resync_anchor,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class VersionInvalidationEvent:
    desk_id: str
    previous_version: int
    active_version: int
    halted_pairs: tuple[str, ...]
    recorded_at: str


@dataclass
class DeskQuarantineStats:
    desk_id: str
    total_quarantined: int = 0
    retained_records: int = 0
    evicted_records: int = 0
    resync_recoveries: int = 0
    last_resync_anchor: int = 0
    counts_by_code: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {
            "desk_id": self.desk_id,
            "total_quarantined": self.total_quarantined,
            "retained_records": self.retained_records,
            "evicted_records": self.evicted_records,
            "resync_recoveries": self.resync_recoveries,
            "last_resync_anchor": self.last_resync_anchor,
            "counts_by_code": dict(sorted(self.counts_by_code.items())),
        }
