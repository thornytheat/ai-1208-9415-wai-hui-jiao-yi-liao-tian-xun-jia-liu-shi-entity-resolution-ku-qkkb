from __future__ import annotations

import base64
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from typing import Any
from urllib.parse import parse_qs, urlparse

from fx_rfq_stream.chat_intake import IntakeError
from fx_rfq_stream.desk_blotter import BlotterError, OptimisticLockError, PairSpec
from fx_rfq_stream.pipeline import FxRfqPipeline, PipelineConfig

DESK_CHUNKS_RE = re.compile(r"^/api/v1/desks/([^/]+)/chunks$")
DESK_FLUSH_RE = re.compile(r"^/api/v1/desks/([^/]+)/flush$")
DESK_RFQS_RE = re.compile(r"^/api/v1/desks/([^/]+)/rfqs$")
DESK_QUARANTINE_RE = re.compile(r"^/api/v1/desks/([^/]+)/quarantine$")

ROUTE_CATALOG = [
    {"method": "GET", "path": "/healthz", "summary": "Service and SQLite WAL health check"},
    {"method": "GET", "path": "/routes", "summary": "Available HTTP API routes"},
    {"method": "POST", "path": "/api/v1/desks", "summary": "Register or resume an FX trading desk stream"},
    {"method": "POST", "path": "/api/v1/desks/<id>/chunks", "summary": "Ingest UTF-8 or base64 chat bytes"},
    {"method": "POST", "path": "/api/v1/desks/<id>/flush", "summary": "Flush EOF on a desk stream"},
    {"method": "GET", "path": "/api/v1/desks/<id>/rfqs", "summary": "List committed RFQs and desk checkpoint"},
    {"method": "GET", "path": "/api/v1/desks/<id>/quarantine", "summary": "Inspect quarantined quotes and resync stats"},
    {"method": "POST", "path": "/api/v1/pair-specs", "summary": "Publish versioned pair specs and notional limits"},
]


class FxRfqHttpServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], pipeline: FxRfqPipeline) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, FxRfqRequestHandler)


class FxRfqRequestHandler(BaseHTTPRequestHandler):
    server: FxRfqHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: dict[str, object]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length_hdr = self.headers.get("Content-Length", "0")
        try:
            length = int(length_hdr)
        except ValueError as exc:
            raise ValueError("invalid Content-Length header") from exc
        if length < 0 or length > 2_000_000:
            raise ValueError("request body length out of bounds")
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return data

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)

        if path == "/healthz":
            snap = self.server.pipeline.active_spec_snapshot()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "service": "fx-rfq-stream",
                    "journal_mode": self.server.pipeline.blotter.journal_mode(),
                    "active_spec_version": snap.version,
                    "active_spec_revision": snap.revision,
                    "pairs_loaded": len(snap.specs),
                },
            )
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
            return

        match_rfqs = DESK_RFQS_RE.match(path)
        if match_rfqs:
            desk_id = match_rfqs.group(1)
            limit = int(query.get("limit", ["200"])[0])
            try:
                data = self.server.pipeline.get_desk_rfqs(desk_id, limit=max(1, min(limit, 1000)))
                self._send_json(HTTPStatus.OK, data)
            except KeyError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "DESK_NOT_FOUND", "message": str(exc)})
            return

        match_qrn = DESK_QUARANTINE_RE.match(path)
        if match_qrn:
            desk_id = match_qrn.group(1)
            limit = int(query.get("limit", ["100"])[0])
            try:
                data = self.server.pipeline.get_desk_quarantine(desk_id, limit=max(1, min(limit, 1000)))
                self._send_json(HTTPStatus.OK, data)
            except KeyError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "DESK_NOT_FOUND", "message": str(exc)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        try:
            body = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON", "message": str(exc)})
            return

        if path == "/api/v1/desks":
            desk_id = str(body.get("desk_id", "")).strip()
            desk_name = str(body.get("desk_name", "")).strip()
            if not desk_id:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "INVALID_DESK_ID", "message": "desk_id is required"},
                )
                return
            try:
                desk = self.server.pipeline.register_desk(desk_id, desk_name)
                self._send_json(HTTPStatus.CREATED, {"desk": desk.to_dict()})
            except (BlotterError, IntakeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": exc.code, "message": exc.message})
            return

        match_chunks = DESK_CHUNKS_RE.match(path)
        if match_chunks:
            desk_id = match_chunks.group(1)
            if "chunk_b64" in body:
                try:
                    raw = base64.b64decode(str(body["chunk_b64"]), validate=True)
                except ValueError as exc:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "INVALID_BASE64", "message": str(exc)},
                    )
                    return
            elif "chunk_text" in body:
                raw = str(body["chunk_text"]).encode("utf-8")
            else:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "MISSING_PAYLOAD", "message": "provide chunk_text or chunk_b64"},
                )
                return

            seq_no = body.get("seq_no")
            if seq_no is not None:
                seq_no = int(seq_no)
            eof = bool(body.get("eof", False))
            try:
                result = self.server.pipeline.ingest_chunk(desk_id, raw, seq_no=seq_no, eof=eof)
                status = (
                    HTTPStatus.TOO_MANY_REQUESTS
                    if result.get("intake_status") == "BACKPRESSURE"
                    else HTTPStatus.OK
                )
                self._send_json(status, result)
            except KeyError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "DESK_NOT_FOUND", "message": str(exc)})
            except IntakeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": exc.code, "message": exc.message})
            return

        match_flush = DESK_FLUSH_RE.match(path)
        if match_flush:
            desk_id = match_flush.group(1)
            try:
                result = self.server.pipeline.flush_desk(desk_id)
                self._send_json(HTTPStatus.OK, result)
            except KeyError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "DESK_NOT_FOUND", "message": str(exc)})
            return

        if path == "/api/v1/pair-specs":
            expected_revision = body.get("expected_revision")
            raw_specs = body.get("specs")
            sync_desks = bool(body.get("sync_desks", True))
            if expected_revision is None or not isinstance(raw_specs, list) or not raw_specs:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "error": "INVALID_REQUEST",
                        "message": "expected_revision and non-empty specs list are required",
                    },
                )
                return
            try:
                specs: list[PairSpec] = []
                for item in raw_specs:
                    pair = str(item["pair"]).upper()
                    base_ccy, quote_ccy = pair.split("/")
                    specs.append(
                        PairSpec(
                            pair=pair,
                            base_ccy=base_ccy,
                            quote_ccy=quote_ccy,
                            min_notional=Decimal(str(item["min_notional"])),
                            max_notional=Decimal(str(item["max_notional"])),
                            allowed_tenors=tuple(str(t).upper() for t in item["allowed_tenors"]),
                            halted=bool(item.get("halted", False)),
                        )
                    )
                result = self.server.pipeline.publish_pair_specs(
                    updates=specs,
                    expected_revision=int(expected_revision),
                    sync_desks=sync_desks,
                )
                self._send_json(HTTPStatus.OK, result)
            except OptimisticLockError as exc:
                self._send_json(
                    HTTPStatus.CONFLICT,
                    {
                        "error": exc.code,
                        "message": exc.message,
                        "expected_revision": exc.expected_revision,
                        "actual_revision": exc.actual_revision,
                    },
                )
            except (BlotterError, KeyError, ValueError, InvalidOperation) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_SPEC", "message": str(exc)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    data_dir: str | None = None,
) -> FxRfqHttpServer:
    pipeline = FxRfqPipeline(PipelineConfig.from_env(data_dir))
    return FxRfqHttpServer((host, port), pipeline)
