from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class TokenKind(str, Enum):
    TRADER_HANDLE = "TRADER_HANDLE"
    ACTION = "ACTION"
    SIDE = "SIDE"
    SIDE_TWO_WAY = "SIDE_TWO_WAY"
    PAIR = "PAIR"
    CURRENCY_SYMBOL = "CURRENCY_SYMBOL"
    AMOUNT = "AMOUNT"
    SCALE_UNIT = "SCALE_UNIT"
    MALFORMED_AMOUNT = "MALFORMED_AMOUNT"
    AT_SIGN = "AT_SIGN"
    TENOR = "TENOR"
    REF_TAG = "REF_TAG"
    REMARK = "REMARK"
    PUNCT = "PUNCT"
    BRACKET_ERROR = "BRACKET_ERROR"
    TURN_END = "TURN_END"
    DECODE_ERROR = "DECODE_ERROR"


class LexerState(str, Enum):
    IDLE = "IDLE"
    WORD = "WORD"
    CJK = "CJK"
    NUMBER = "NUMBER"
    LEADING_COMMA = "LEADING_COMMA"
    BRACKET = "BRACKET"
    QUOTED = "QUOTED"


@dataclass(frozen=True)
class LexerConfig:
    max_token_chars: int = 512
    max_bracket_depth: int = 4


@dataclass(frozen=True)
class LexToken:
    kind: TokenKind
    raw: str
    normalized: str
    byte_start: int
    byte_end: int
    char_start: int
    char_end: int
    line_no: int
    error_detail: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "kind": self.kind.value,
            "raw": self.raw,
            "normalized": self.normalized,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "line_no": self.line_no,
            "error_detail": self.error_detail,
        }
