from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile

from fx_rfq_stream.pipeline import FxRfqPipeline, PipelineConfig
from fx_rfq_stream.server import create_server


def _default_fixture_path() -> Path | None:
    candidate = Path(__file__).resolve().parents[2] / "fixtures" / "sample_workload.json"
    return candidate if candidate.is_file() else None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fx-rfq-stream",
        description="Streaming FX trader chat RFQ entity parser CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end streaming FX RFQ demo")
    p_demo.add_argument("--data-dir", default=None, help="Directory for SQLite WAL blotter")
    p_demo.add_argument("--fixture", default=None, help="Optional JSON workload fixture")

    p_bench = sub.add_parser("bench", help="Run throughput, P95 latency, and memory benchmark")
    p_bench.add_argument("--items", type=int, default=1500, help="Number of chat turns to parse")
    p_bench.add_argument("--chunk-size", type=int, default=128, help="Chunk size in bytes")

    p_fuzz = sub.add_parser("fuzz", help="Run adversarial split-cut fuzz suite")
    p_fuzz.add_argument("--seed", type=int, default=2026, help="PRNG seed")
    p_fuzz.add_argument("--iterations", type=int, default=60, help="Number of adversarial streams")

    p_serve = sub.add_parser("serve", help="Run ThreadingHTTPServer API")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind address")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")
    p_serve.add_argument("--data-dir", default=None, help="Directory for SQLite WAL blotter")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        fixture = Path(args.fixture) if args.fixture else _default_fixture_path()
        if args.data_dir:
            pipeline = FxRfqPipeline(PipelineConfig.from_env(args.data_dir))
            try:
                result = pipeline.run_demo(fixture_path=fixture)
            finally:
                pipeline.close()
        else:
            with tempfile.TemporaryDirectory(prefix="fx_rfq_demo_") as tmp:
                pipeline = FxRfqPipeline(PipelineConfig.from_env(tmp))
                try:
                    result = pipeline.run_demo(fixture_path=fixture)
                finally:
                    pipeline.close()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    if args.command == "bench":
        with tempfile.TemporaryDirectory(prefix="fx_rfq_bench_") as tmp:
            pipeline = FxRfqPipeline(PipelineConfig.from_env(tmp))
            try:
                report = pipeline.run_benchmark(items=args.items, chunk_size=args.chunk_size)
            finally:
                pipeline.close()
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0

    if args.command == "fuzz":
        with tempfile.TemporaryDirectory(prefix="fx_rfq_fuzz_") as tmp:
            pipeline = FxRfqPipeline(PipelineConfig.from_env(tmp))
            try:
                report = pipeline.run_fuzz(seed=args.seed, iterations=args.iterations)
            finally:
                pipeline.close()
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0 if report.equivalence_failures == 0 and not report.unhandled_errors else 1

    if args.command == "serve":
        server = create_server(host=args.host, port=args.port, data_dir=args.data_dir)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            server.pipeline.close()
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
