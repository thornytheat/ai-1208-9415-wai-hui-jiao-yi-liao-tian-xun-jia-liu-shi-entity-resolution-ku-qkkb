from __future__ import annotations

import base64
from decimal import Decimal
import io
import json
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from fx_rfq_stream.cli import main as cli_main
from fx_rfq_stream.desk_blotter import PairSpec
from fx_rfq_stream.pipeline import FxRfqPipeline, PipelineConfig
from fx_rfq_stream.server import create_server


def _http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestCliHttpE2E(unittest.TestCase):
    def test_cross_module_version_propagation_blocks_stale_and_overlimit_quotes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="e2e_ver_") as tmp:
            pipe = FxRfqPipeline(PipelineConfig.from_env(tmp))
            try:
                pipe.register_desk("ldn-e2e", "London E2E")
                r1 = pipe.ingest_chunk("ldn-e2e", b"BUY EUR/USD 5,000,000 @ SPOT [ref=V1-OK]\n")
                self.assertEqual(len(r1["committed_rfqs"]), 1)

                # Tighten EUR/USD max_notional to 2,000,000 WITHOUT syncing desk first -> stale version blocked
                snap = pipe.active_spec_snapshot()
                eur = snap.get_pair("EUR/USD")
                assert eur is not None
                tightened = PairSpec(
                    pair="EUR/USD",
                    base_ccy="EUR",
                    quote_ccy="USD",
                    min_notional=eur.min_notional,
                    max_notional=Decimal("2000000"),
                    allowed_tenors=eur.allowed_tenors,
                    halted=False,
                )
                pipe.publish_pair_specs([tightened], expected_revision=snap.revision, sync_desks=False)

                r2 = pipe.ingest_chunk("ldn-e2e", b"BUY EUR/USD 500,000 @ SPOT [ref=V1-STALE]\n")
                self.assertEqual(len(r2["committed_rfqs"]), 0)
                self.assertEqual(r2["quarantined"][0]["error_code"], "STALE_SPEC_VERSION")

                # Sync desk to v2 -> 500,000 passes, 3,000,000 blocked by tightened ceiling
                pipe.sync_desk_to_active_spec("ldn-e2e")
                r3 = pipe.ingest_chunk("ldn-e2e", b"BUY EUR/USD 500,000 @ SPOT [ref=V2-OK]\n")
                r4 = pipe.ingest_chunk("ldn-e2e", b"BUY EUR/USD 3,000,000 @ SPOT [ref=V2-OVER]\n")
                self.assertEqual(len(r3["committed_rfqs"]), 1)
                self.assertEqual(r4["quarantined"][0]["error_code"], "NOTIONAL_LIMIT_EXCEEDED")
            finally:
                pipe.close()

    def test_cli_demo_returns_valid_json_with_cut_equivalence(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["demo"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["cut_equivalence"]["all_equivalent"])
        self.assertEqual(data["journal_mode"], "wal")
        self.assertGreaterEqual(data["accepted_rfqs"], 4)

    def test_cli_bench_outputs_metrics_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "300", "--chunk-size", "64"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["turns"], 300)
        self.assertGreater(data["turns_per_sec"], 0)
        self.assertGreater(data["peak_memory_bytes"], 0)

    def test_cli_fuzz_exits_zero_with_zero_equivalence_failures(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["fuzz", "--seed", "101", "--iterations", "20"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["equivalence_failures"], 0)
        self.assertEqual(data["unhandled_errors"], [])

    def test_http_server_streaming_chunks_split_commas_and_blotter_query(self) -> None:
        with tempfile.TemporaryDirectory(prefix="http_e2e_") as tmp:
            server = create_server(host="127.0.0.1", port=0, data_dir=tmp)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                st, health = _http_json(f"{base}/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "wal")

                st, routes = _http_json(f"{base}/routes")
                self.assertEqual(st, 200)
                self.assertGreaterEqual(len(routes["routes"]), 6)

                st, desk = _http_json(
                    f"{base}/api/v1/desks",
                    method="POST",
                    payload={"desk_id": "ldn-http", "desk_name": "London HTTP"},
                )
                self.assertEqual(st, 201)
                self.assertEqual(desk["desk"]["desk_id"], "ldn-http")

                # Split EUR symbol and comma-grouped notional across three separate HTTP POST chunks
                full_bytes = "BUY EUR/USD €1,250,000.50 @ SPOT [ref=HTTP-1] 欧元\n".encode("utf-8")
                parts = [full_bytes[:14], full_bytes[14:18], full_bytes[18:]]
                committed_total = []
                for idx, part in enumerate(parts, start=1):
                    st, res = _http_json(
                        f"{base}/api/v1/desks/ldn-http/chunks",
                        method="POST",
                        payload={
                            "chunk_b64": base64.b64encode(part).decode("ascii"),
                            "seq_no": idx,
                        },
                    )
                    self.assertEqual(st, 200)
                    committed_total.extend(res["committed_rfqs"])

                self.assertEqual(len(committed_total), 1)
                self.assertEqual(committed_total[0]["notional"], "1250000.50")

                st, rfq_list = _http_json(f"{base}/api/v1/desks/ldn-http/rfqs")
                self.assertEqual(st, 200)
                self.assertEqual(rfq_list["rfq_count"], 1)
                self.assertEqual(rfq_list["rfqs"][0]["ref_id"], "HTTP-1")
            finally:
                server.shutdown()
                server.server_close()
                server.pipeline.close()

    def test_http_pair_specs_optimistic_lock_and_quarantine_endpoint(self) -> None:
        with tempfile.TemporaryDirectory(prefix="http_spec_") as tmp:
            server = create_server(host="127.0.0.1", port=0, data_dir=tmp)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                _http_json(f"{base}/api/v1/desks", method="POST", payload={"desk_id": "nyc-http"})
                st, pub = _http_json(
                    f"{base}/api/v1/pair-specs",
                    method="POST",
                    payload={
                        "expected_revision": 1,
                        "sync_desks": True,
                        "specs": [
                            {
                                "pair": "EUR/USD",
                                "min_notional": "10000",
                                "max_notional": "500000",
                                "allowed_tenors": ["SPOT", "1M"],
                                "halted": False,
                            }
                        ],
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(pub["active_spec"]["version"], 2)

                # Conflict on stale revision
                st_conflict, err = _http_json(
                    f"{base}/api/v1/pair-specs",
                    method="POST",
                    payload={
                        "expected_revision": 1,
                        "specs": [
                            {
                                "pair": "EUR/USD",
                                "min_notional": "10000",
                                "max_notional": "500000",
                                "allowed_tenors": ["SPOT"],
                            }
                        ],
                    },
                )
                self.assertEqual(st_conflict, 409)
                self.assertEqual(err["error"], "OPTIMISTIC_LOCK_CONFLICT")

                # Trigger over-limit + EOF truncation quarantine
                _http_json(
                    f"{base}/api/v1/desks/nyc-http/chunks",
                    method="POST",
                    payload={"chunk_text": "BUY EUR/USD 1,000,000 @ SPOT\nBUY EUR/USD 1,250,"},
                )
                st_flush, flush_res = _http_json(f"{base}/api/v1/desks/nyc-http/flush", method="POST", payload={})
                self.assertEqual(st_flush, 200)
                self.assertEqual(len(flush_res["quarantined"]), 1)

                st_q, q_data = _http_json(f"{base}/api/v1/desks/nyc-http/quarantine")
                self.assertEqual(st_q, 200)
                self.assertEqual(q_data["stats"]["total_quarantined"], 2)
            finally:
                server.shutdown()
                server.server_close()
                server.pipeline.close()


if __name__ == "__main__":
    unittest.main()
