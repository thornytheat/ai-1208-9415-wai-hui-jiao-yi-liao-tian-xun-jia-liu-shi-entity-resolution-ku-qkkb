from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class OffsetPoint:
    byte_offset: int
    char_offset: int
    line_no: int
    col_no: int


@dataclass(frozen=True)
class DecodedChar:
    char: str
    byte_start: int
    byte_end: int
    char_index: int
    line_no: int
    col_no: int


@dataclass(frozen=True)
class DecodeErrorSpan:
    byte_start: int
    byte_end: int
    raw_hex: str
    reason: str


@dataclass(frozen=True)
class DecoderStateSnapshot:
    byte_offset: int
    char_offset: int
    line_no: int
    col_no: int
    pending_bytes: int
    bom_stripped: bool
    pending_cr: bool
    error_count: int


@dataclass
class DecodeOutput:
    text: str
    chars: list[DecodedChar] = field(default_factory=list)
    errors: list[DecodeErrorSpan] = field(default_factory=list)
    bom_stripped_now: bool = False
    end_point: OffsetPoint = field(
        default_factory=lambda: OffsetPoint(0, 0, 1, 0)
    )
