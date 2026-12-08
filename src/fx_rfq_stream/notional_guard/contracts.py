from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum

from fx_rfq_stream.ambiguous_quotes.contracts import QuarantineErrorCode


class DecisionStatus(str, Enum):
    ACCEPTED = "ACCEPTED"
    QUARANTINED = "QUARANTINED"


@dataclass(frozen=True)
class GuardPolicyConfig:
    strict_version_match: bool = True
    require_currency_prefix_match: bool = True
    default_tenor: str = "SPOT"
    allow_cancel_without_amount: bool = True


@dataclass(frozen=True)
class NormalizedRfq:
    idempotency_key: str
    desk_id: str
    turn_seq: int
    trader_handle: str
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

    def equivalence_tuple(self) -> tuple[object, ...]:
        return (
            self.turn_seq,
            self.ref_id,
            self.action,
            self.side,
            self.pair,
            str(self.notional),
            self.tenor,
            self.spec_version,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "idempotency_key": self.idempotency_key,
            "desk_id": self.desk_id,
            "turn_seq": self.turn_seq,
            "trader_handle": self.trader_handle,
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
        }


@dataclass(frozen=True)
class QuarantineCandidate:
    desk_id: str
    turn_seq: int
    error_code: QuarantineErrorCode
    reason: str
    raw_excerpt: str
    byte_offset: int
    spec_version: int
    resync_anchor: int


@dataclass(frozen=True)
class GuardDecision:
    status: DecisionStatus
    rfq: NormalizedRfq | None = None
    quarantine: QuarantineCandidate | None = None
