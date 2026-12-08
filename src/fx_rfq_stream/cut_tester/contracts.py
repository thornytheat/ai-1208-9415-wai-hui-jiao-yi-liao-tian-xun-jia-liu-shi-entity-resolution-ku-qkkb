from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class CutProfileResult:
    profile_name: str
    chunk_count: int
    accepted_signatures: tuple[tuple[object, ...], ...]
    quarantine_signatures: tuple[tuple[int, str], ...]
    matches_baseline: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "profile_name": self.profile_name,
            "chunk_count": self.chunk_count,
            "accepted_count": len(self.accepted_signatures),
            "quarantine_count": len(self.quarantine_signatures),
            "matches_baseline": self.matches_baseline,
        }


@dataclass(frozen=True)
class CutEquivalenceReport:
    total_bytes: int
    baseline_accepted: int
    baseline_quarantined: int
    all_equivalent: bool
    profiles: tuple[CutProfileResult, ...]
    mismatches: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "total_bytes": self.total_bytes,
            "baseline_accepted": self.baseline_accepted,
            "baseline_quarantined": self.baseline_quarantined,
            "all_equivalent": self.all_equivalent,
            "profiles": [p.to_dict() for p in self.profiles],
            "mismatches": list(self.mismatches),
        }


@dataclass(frozen=True)
class BenchmarkReport:
    turns: int
    total_bytes: int
    chunk_size: int
    chunk_count: int
    accepted_rfqs: int
    quarantined_turns: int
    elapsed_ms: float
    turns_per_sec: float
    bytes_per_sec: float
    p50_chunk_ms: float
    p95_chunk_ms: float
    peak_memory_bytes: int

    def to_dict(self) -> dict[str, object]:
        return {
            "turns": self.turns,
            "total_bytes": self.total_bytes,
            "chunk_size": self.chunk_size,
            "chunk_count": self.chunk_count,
            "accepted_rfqs": self.accepted_rfqs,
            "quarantined_turns": self.quarantined_turns,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "turns_per_sec": round(self.turns_per_sec, 2),
            "bytes_per_sec": round(self.bytes_per_sec, 2),
            "p50_chunk_ms": round(self.p50_chunk_ms, 4),
            "p95_chunk_ms": round(self.p95_chunk_ms, 4),
            "peak_memory_bytes": self.peak_memory_bytes,
        }


@dataclass(frozen=True)
class FuzzReport:
    seed: int
    iterations: int
    total_bytes_tested: int
    equivalence_passes: int
    equivalence_failures: int
    accepted_total: int
    quarantined_total: int
    quarantine_by_code: dict[str, int] = field(default_factory=dict)
    unhandled_errors: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "seed": self.seed,
            "iterations": self.iterations,
            "total_bytes_tested": self.total_bytes_tested,
            "equivalence_passes": self.equivalence_passes,
            "equivalence_failures": self.equivalence_failures,
            "accepted_total": self.accepted_total,
            "quarantined_total": self.quarantined_total,
            "quarantine_by_code": dict(sorted(self.quarantine_by_code.items())),
            "unhandled_errors": list(self.unhandled_errors),
        }
