from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal


class BlotterError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class OptimisticLockError(BlotterError):
    def __init__(self, expected_revision: int, actual_revision: int, scope: str) -> None:
        super().__init__(
            "OPTIMISTIC_LOCK_CONFLICT",
            f"optimistic lock conflict on {scope}: expected revision {expected_revision}, actual {actual_revision}",
        )
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision
        self.scope = scope


@dataclass(frozen=True)
class PairSpec:
    pair: str
    base_ccy: str
    quote_ccy: str
    min_notional: Decimal
    max_notional: Decimal
    allowed_tenors: tuple[str, ...]
    halted: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "pair": self.pair,
            "base_ccy": self.base_ccy,
            "quote_ccy": self.quote_ccy,
            "min_notional": str(self.min_notional),
            "max_notional": str(self.max_notional),
            "allowed_tenors": list(self.allowed_tenors),
            "halted": self.halted,
        }


@dataclass(frozen=True)
class SpecVersionSnapshot:
    version: int
    revision: int
    updated_at: str
    specs: dict[str, PairSpec] = field(default_factory=dict)

    def get_pair(self, pair: str) -> PairSpec | None:
        return self.specs.get(pair.upper())

    def inverted_match(self, pair: str) -> str | None:
        parts = pair.upper().split("/")
        if len(parts) != 2:
            return None
        candidate = f"{parts[1]}/{parts[0]}"
        if candidate in self.specs:
            return candidate
        return None

    def to_dict(self) -> dict[str, object]:
        return {
            "version": self.version,
            "revision": self.revision,
            "updated_at": self.updated_at,
            "pairs": {k: v.to_dict() for k, v in sorted(self.specs.items())},
        }


@dataclass(frozen=True)
class DeskRecord:
    desk_id: str
    desk_name: str
    active_spec_version: int
    status: str
    revision: int
    created_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "desk_id": self.desk_id,
            "desk_name": self.desk_name,
            "active_spec_version": self.active_spec_version,
            "status": self.status,
            "revision": self.revision,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class DeskCheckpoint:
    desk_id: str
    byte_offset: int
    char_offset: int
    turn_seq: int
    spec_version: int
    updated_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "desk_id": self.desk_id,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "turn_seq": self.turn_seq,
            "spec_version": self.spec_version,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class CommittedRfq:
    idempotency_key: str
    rfq_id: str
    desk_id: str
    turn_seq: int
    ref_id: str
    action: str
    side: str
    pair: str
    base_ccy: str
    quote_ccy: str
    notional: Decimal
    tenor: str
    spec_version: int
    byte_start: int
    byte_end: int
    remarks: str
    created_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "idempotency_key": self.idempotency_key,
            "rfq_id": self.rfq_id,
            "desk_id": self.desk_id,
            "turn_seq": self.turn_seq,
            "ref_id": self.ref_id,
            "action": self.action,
            "side": self.side,
            "pair": self.pair,
            "base_ccy": self.base_ccy,
            "quote_ccy": self.quote_ccy,
            "notional": str(self.notional),
            "tenor": self.tenor,
            "spec_version": self.spec_version,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "remarks": self.remarks,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class QuarantineAuditEntry:
    record_id: str
    desk_id: str
    turn_seq: int
    error_code: str
    reason: str
    raw_excerpt: str
    byte_offset: int
    spec_version: int
    resync_anchor: int
    created_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "record_id": self.record_id,
            "desk_id": self.desk_id,
            "turn_seq": self.turn_seq,
            "error_code": self.error_code,
            "reason": self.reason,
            "raw_excerpt": self.raw_excerpt,
            "byte_offset": self.byte_offset,
            "spec_version": self.spec_version,
            "resync_anchor": self.resync_anchor,
            "created_at": self.created_at,
        }
