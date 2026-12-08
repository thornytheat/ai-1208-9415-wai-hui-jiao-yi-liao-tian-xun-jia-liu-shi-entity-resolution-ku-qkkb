from __future__ import annotations

from collections import deque
import threading
import time

from .contracts import (
    ChunkEnvelope,
    DeskBufferMetrics,
    IntakeConfig,
    IntakeError,
    IntakeResult,
    IntakeStatus,
)


class DeskStreamQueue:
    """Bounded byte queue for a single FX trader chat desk."""

    def __init__(self, desk_id: str, config: IntakeConfig) -> None:
        if not desk_id or not desk_id.strip():
            raise IntakeError("INVALID_DESK_ID", "desk_id must be non-empty")
        config.validate()
        self._desk_id = desk_id.strip()
        self._config = config
        self._chunks: deque[ChunkEnvelope] = deque()
        self._seen_seqs: set[int] = set()
        self._seen_order: deque[int] = deque()
        self._max_seen_window = 4096
        self._metrics = DeskBufferMetrics(desk_id=self._desk_id)
        self._lock = threading.RLock()

    @property
    def desk_id(self) -> str:
        return self._desk_id

    @property
    def high_watermark_bytes(self) -> int:
        return int(self._config.max_buffer_bytes * self._config.high_watermark_ratio)

    def _record_seq(self, seq_no: int) -> None:
        self._seen_seqs.add(seq_no)
        self._seen_order.append(seq_no)
        while len(self._seen_order) > self._max_seen_window:
            oldest = self._seen_order.popleft()
            self._seen_seqs.discard(oldest)

    def enqueue(
        self,
        payload: bytes,
        seq_no: int | None = None,
        eof: bool = False,
    ) -> IntakeResult:
        if not isinstance(payload, (bytes, bytearray, memoryview)):
            raise IntakeError("INVALID_PAYLOAD", "payload must be bytes-like", self._desk_id)
        raw = bytes(payload)
        with self._lock:
            resolved_seq = (self._metrics.last_seq_no + 1) if seq_no is None else seq_no
            if self._metrics.closed:
                return IntakeResult(
                    status=IntakeStatus.DESK_CLOSED,
                    desk_id=self._desk_id,
                    seq_no=resolved_seq,
                    buffered_bytes=self._metrics.buffered_bytes,
                    high_watermark_active=self._metrics.buffered_bytes >= self.high_watermark_bytes,
                    reason="desk stream is closed",
                )
            if resolved_seq < 0:
                self._metrics.out_of_order_rejects += 1
                return IntakeResult(
                    status=IntakeStatus.OUT_OF_ORDER,
                    desk_id=self._desk_id,
                    seq_no=resolved_seq,
                    buffered_bytes=self._metrics.buffered_bytes,
                    high_watermark_active=self._metrics.buffered_bytes >= self.high_watermark_bytes,
                    reason="sequence number must be non-negative",
                )
            if resolved_seq in self._seen_seqs:
                self._metrics.duplicate_chunks += 1
                return IntakeResult(
                    status=IntakeStatus.DUPLICATE,
                    desk_id=self._desk_id,
                    seq_no=resolved_seq,
                    buffered_bytes=self._metrics.buffered_bytes,
                    high_watermark_active=self._metrics.buffered_bytes >= self.high_watermark_bytes,
                    reason="duplicate chunk sequence ignored",
                )
            if resolved_seq <= self._metrics.last_seq_no:
                self._metrics.out_of_order_rejects += 1
                return IntakeResult(
                    status=IntakeStatus.OUT_OF_ORDER,
                    desk_id=self._desk_id,
                    seq_no=resolved_seq,
                    buffered_bytes=self._metrics.buffered_bytes,
                    high_watermark_active=self._metrics.buffered_bytes >= self.high_watermark_bytes,
                    reason=(
                        f"sequence {resolved_seq} behind last accepted "
                        f"{self._metrics.last_seq_no}"
                    ),
                )
            if len(raw) > self._config.max_chunk_bytes:
                self._metrics.oversized_rejects += 1
                return IntakeResult(
                    status=IntakeStatus.CHUNK_TOO_LARGE,
                    desk_id=self._desk_id,
                    seq_no=resolved_seq,
                    buffered_bytes=self._metrics.buffered_bytes,
                    high_watermark_active=self._metrics.buffered_bytes >= self.high_watermark_bytes,
                    reason=f"chunk size {len(raw)} exceeds max_chunk_bytes {self._config.max_chunk_bytes}",
                )
            if self._metrics.buffered_bytes + len(raw) > self._config.max_buffer_bytes:
                self._metrics.backpressure_events += 1
                return IntakeResult(
                    status=IntakeStatus.BACKPRESSURE,
                    desk_id=self._desk_id,
                    seq_no=resolved_seq,
                    buffered_bytes=self._metrics.buffered_bytes,
                    high_watermark_active=True,
                    reason=(
                        f"buffer occupancy {self._metrics.buffered_bytes} + {len(raw)} "
                        f"exceeds limit {self._config.max_buffer_bytes}"
                    ),
                )

            envelope = ChunkEnvelope(
                desk_id=self._desk_id,
                seq_no=resolved_seq,
                payload=raw,
                received_at_ms=int(time.time() * 1000),
                eof=eof,
            )
            self._chunks.append(envelope)
            self._record_seq(resolved_seq)
            self._metrics.last_seq_no = resolved_seq
            self._metrics.buffered_bytes += len(raw)
            self._metrics.queued_chunks = len(self._chunks)
            self._metrics.total_bytes_in += len(raw)
            self._metrics.accepted_chunks += 1
            if eof:
                self._metrics.eof_received = True
            hwm = self._metrics.buffered_bytes >= self.high_watermark_bytes
            if hwm:
                self._metrics.high_watermark_hits += 1
            return IntakeResult(
                status=IntakeStatus.ACCEPTED,
                desk_id=self._desk_id,
                seq_no=resolved_seq,
                buffered_bytes=self._metrics.buffered_bytes,
                high_watermark_active=hwm,
                accepted_bytes=len(raw),
            )

    def drain(self, max_bytes: int | None = None) -> list[ChunkEnvelope]:
        with self._lock:
            if max_bytes is not None and max_bytes <= 0:
                return []
            drained: list[ChunkEnvelope] = []
            consumed = 0
            while self._chunks:
                head = self._chunks[0]
                if max_bytes is not None and drained and consumed + len(head.payload) > max_bytes:
                    break
                item = self._chunks.popleft()
                drained.append(item)
                consumed += len(item.payload)
                self._metrics.buffered_bytes -= len(item.payload)
                self._metrics.total_bytes_drained += len(item.payload)
                if max_bytes is not None and consumed >= max_bytes:
                    break
            self._metrics.queued_chunks = len(self._chunks)
            return drained

    def close(self) -> None:
        with self._lock:
            self._metrics.closed = True

    def metrics(self) -> DeskBufferMetrics:
        with self._lock:
            return DeskBufferMetrics(
                desk_id=self._metrics.desk_id,
                buffered_bytes=self._metrics.buffered_bytes,
                queued_chunks=self._metrics.queued_chunks,
                total_bytes_in=self._metrics.total_bytes_in,
                total_bytes_drained=self._metrics.total_bytes_drained,
                accepted_chunks=self._metrics.accepted_chunks,
                duplicate_chunks=self._metrics.duplicate_chunks,
                backpressure_events=self._metrics.backpressure_events,
                oversized_rejects=self._metrics.oversized_rejects,
                out_of_order_rejects=self._metrics.out_of_order_rejects,
                high_watermark_hits=self._metrics.high_watermark_hits,
                last_seq_no=self._metrics.last_seq_no,
                eof_received=self._metrics.eof_received,
                closed=self._metrics.closed,
            )


class ChatIntakeService:
    """Multi-desk trader chat stream intake coordinator."""

    def __init__(self, config: IntakeConfig | None = None) -> None:
        self._config = config or IntakeConfig()
        self._config.validate()
        self._desks: dict[str, DeskStreamQueue] = {}
        self._lock = threading.RLock()

    def register_desk(self, desk_id: str) -> DeskStreamQueue:
        clean_id = desk_id.strip()
        if not clean_id:
            raise IntakeError("INVALID_DESK_ID", "desk_id must be non-empty")
        with self._lock:
            if clean_id in self._desks:
                return self._desks[clean_id]
            if len(self._desks) >= self._config.max_desks:
                raise IntakeError(
                    "DESK_LIMIT_REACHED",
                    f"active desk count reached max_desks={self._config.max_desks}",
                    clean_id,
                )
            queue = DeskStreamQueue(clean_id, self._config)
            self._desks[clean_id] = queue
            return queue

    def get_desk(self, desk_id: str) -> DeskStreamQueue:
        with self._lock:
            queue = self._desks.get(desk_id)
            if queue is None:
                raise IntakeError("DESK_NOT_FOUND", f"desk '{desk_id}' is not registered", desk_id)
            return queue

    def ingest_chunk(
        self,
        desk_id: str,
        payload: bytes,
        seq_no: int | None = None,
        eof: bool = False,
    ) -> IntakeResult:
        queue = self.get_desk(desk_id)
        return queue.enqueue(payload=payload, seq_no=seq_no, eof=eof)

    def drain_desk(self, desk_id: str, max_bytes: int | None = None) -> list[ChunkEnvelope]:
        queue = self.get_desk(desk_id)
        return queue.drain(max_bytes=max_bytes)

    def close_desk(self, desk_id: str) -> None:
        queue = self.get_desk(desk_id)
        queue.close()

    def list_desk_metrics(self) -> list[DeskBufferMetrics]:
        with self._lock:
            return [q.metrics() for q in self._desks.values()]

    def aggregate_backpressure(self) -> dict[str, int]:
        with self._lock:
            metrics = [q.metrics() for q in self._desks.values()]
            return {
                "active_desks": len(metrics),
                "total_buffered_bytes": sum(m.buffered_bytes for m in metrics),
                "total_backpressure_events": sum(m.backpressure_events for m in metrics),
                "total_duplicate_chunks": sum(m.duplicate_chunks for m in metrics),
                "total_oversized_rejects": sum(m.oversized_rejects for m in metrics),
            }
