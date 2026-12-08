from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class RfqAction(str, Enum):
    NEW = "NEW"
    AMEND = "AMEND"
    CANCEL = "CANCEL"


@dataclass(frozen=True)
class FsmConfig:
    max_tokens_per_turn: int = 96
    max_pending_chars: int = 4096
    max_nesting_depth: int = 4
    require_turn_delimiter: bool = True


@dataclass(frozen=True)
class DraftRfqIntent:
    desk_id: str
    turn_seq: int
    spec_version: int
    trader_handle: str
    action: RfqAction
    sides_seen: tuple[str, ...]
    has_two_way: bool
    pair: str
    extra_pairs: tuple[str, ...]
    currency_prefix: str
    amount_raw: str
    amount_normalized: str
    malformed_amount_raw: str
    malformed_amount_detail: str
    tenor: str
    tenor_missing_after_at: bool
    unsupported_tenor_raw: str
    ref_id: str
    remarks: str
    raw_excerpt: str
    byte_start: int
    byte_end: int
    char_start: int
    char_end: int
    eof_truncated: bool = False
    turn_limit_exceeded: bool = False
    limit_reason: str = ""
    has_decode_error: bool = False
    token_count: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "desk_id": self.desk_id,
            "turn_seq": self.turn_seq,
            "spec_version": self.spec_version,
            "trader_handle": self.trader_handle,
            "action": self.action.value,
            "sides_seen": list(self.sides_seen),
            "has_two_way": self.has_two_way,
            "pair": self.pair,
            "currency_prefix": self.currency_prefix,
            "amount_raw": self.amount_raw,
            "amount_normalized": self.amount_normalized,
            "tenor": self.tenor,
            "ref_id": self.ref_id,
            "remarks": self.remarks,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "eof_truncated": self.eof_truncated,
            "turn_limit_exceeded": self.turn_limit_exceeded,
        }


@dataclass
class FsmMetrics:
    desk_id: str
    completed_turns: int = 0
    truncated_eof_turns: int = 0
    oversized_turns: int = 0
    amend_turns: int = 0
    cancel_turns: int = 0
    active_spec_version: int = 1
    pending_tokens: int = 0
    pending_chars: int = 0
    last_byte_end: int = 0
    extra: dict[str, int] = field(default_factory=dict)
