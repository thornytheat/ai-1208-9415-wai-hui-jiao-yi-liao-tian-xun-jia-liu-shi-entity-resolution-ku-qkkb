from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class IntakeStatus(str, Enum):
    ACCEPTED = "ACCEPTED"
    DUPLICATE = "DUPLICATE"
    BACKPRESSURE = "BACKPRESSURE"
    CHUNK_TOO_LARGE = "CHUNK_TOO_LARGE"
    DESK_CLOSED = "DESK_CLOSED"
    OUT_OF_ORDER = "OUT_OF_ORDER"


class IntakeError(Exception):
    def __init__(self, code: str, message: str, desk_id: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.desk_id = desk_id


@dataclass(frozen=True)
class IntakeConfig:
    max_buffer_bytes: int = 65536
    max_chunk_bytes: int = 16384
    high_watermark_ratio: float = 0.8
    max_desks: int = 128

    def validate(self) -> None:
        if self.max_buffer_bytes < 64:
            raise IntakeError("INVALID_CONFIG", "max_buffer_bytes must be >= 64")
        if self.max_chunk_bytes < 1 or self.max_chunk_bytes > self.max_buffer_bytes:
            raise IntakeError(
                "INVALID_CONFIG",
                "max_chunk_bytes must be between 1 and max_buffer_bytes",
            )
        if not (0.1 <= self.high_watermark_ratio <= 1.0):
            raise IntakeError(
                "INVALID_CONFIG",
                "high_watermark_ratio must be in [0.1, 1.0]",
            )
        if self.max_desks < 1:
            raise IntakeError("INVALID_CONFIG", "max_desks must be >= 1")


@dataclass(frozen=True)
class ChunkEnvelope:
    desk_id: str
    seq_no: int
    payload: bytes
    received_at_ms: int
    eof: bool = False


@dataclass(frozen=True)
class IntakeResult:
    status: IntakeStatus
    desk_id: str
    seq_no: int
    buffered_bytes: int
    high_watermark_active: bool
    accepted_bytes: int = 0
    reason: str = ""


@dataclass
class DeskBufferMetrics:
    desk_id: str
    buffered_bytes: int = 0
    queued_chunks: int = 0
    total_bytes_in: int = 0
    total_bytes_drained: int = 0
    accepted_chunks: int = 0
    duplicate_chunks: int = 0
    backpressure_events: int = 0
    oversized_rejects: int = 0
    out_of_order_rejects: int = 0
    high_watermark_hits: int = 0
    last_seq_no: int = -1
    eof_received: bool = False
    closed: bool = False
    extra_tags: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {
            "desk_id": self.desk_id,
            "buffered_bytes": self.buffered_bytes,
            "queued_chunks": self.queued_chunks,
            "total_bytes_in": self.total_bytes_in,
            "total_bytes_drained": self.total_bytes_drained,
            "accepted_chunks": self.accepted_chunks,
            "duplicate_chunks": self.duplicate_chunks,
            "backpressure_events": self.backpressure_events,
            "oversized_rejects": self.oversized_rejects,
            "out_of_order_rejects": self.out_of_order_rejects,
            "high_watermark_hits": self.high_watermark_hits,
            "last_seq_no": self.last_seq_no,
            "eof_received": self.eof_received,
            "closed": self.closed,
        }
