"""Stdlib ThreadingHTTPServer API and pure request dispatcher for pay_risk_features."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import tempfile
from typing import Any
from urllib.parse import parse_qs, urlparse

from pay_risk_features import __version__
from pay_risk_features.cli import PayRiskFeaturePipeline
from pay_risk_features.contract_version_store import (
    OptimisticLockConflictError,
    SchemaWindowOverlapError,
    WithdrawnContractError,
)
from pay_risk_features.contract_withdrawal_comp import (
    InvalidFallbackContractError,
    WithdrawalCompensationError,
    WithdrawalNotFoundError,
)
from pay_risk_features.feature_compat_ledger import ReconciliationIntegrityError

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP API route catalog"},
    {"method": "GET", "path": "/api/contracts", "summary": "List registered schema contracts"},
    {"method": "POST", "path": "/api/contracts", "summary": "Register new schema contract"},
    {"method": "POST", "path": "/api/contracts/activate", "summary": "Activate or update contract with CAS lock"},
    {"method": "POST", "path": "/api/contracts/withdraw", "summary": "Emergency-withdraw an effective contract atomically"},
    {"method": "GET", "path": "/api/withdrawals", "summary": "List emergency withdrawal events"},
    {"method": "POST", "path": "/api/compensation/run", "summary": "Compensate tainted batches under a withdrawal"},
    {"method": "GET", "path": "/api/compensation/entries", "summary": "Query idempotent, traceable compensation ledger entries"},
    {"method": "POST", "path": "/api/delivery/ack", "summary": "Acknowledge that frame recommendation results were already sent"},
    {"method": "GET", "path": "/api/drift", "summary": "Inspect persisted PSI drift flags"},
    {"method": "POST", "path": "/api/features/assemble", "summary": "Run full feature upgrade, drift guard, and frame build"},
    {"method": "POST", "path": "/api/features/degraded-drill", "summary": "Run degraded batch drill covering all boundary constraints"},
    {"method": "GET", "path": "/api/ledger", "summary": "Query compatibility reconciliation ledger"},
    {"method": "POST", "path": "/api/ledger/export", "summary": "Atomically export reconciliation ledger JSON"},
)


class PayRiskApiApp:
    """Framework-free HTTP dispatcher backed by PayRiskFeaturePipeline."""

    def __init__(
        self,
        db_path: Path | str | None = None,
        policy_path: Path | str | None = None,
        sample_dir: Path | str | None = None,
    ) -> None:
        resolved_db = (
            Path(db_path)
            if db_path is not None
            else Path(
                os.environ.get(
                    "PAY_RISK_DB_PATH",
                    str(Path(tempfile.gettempdir()) / "pay_risk_features_api.sqlite3"),
                )
            )
        )
        self.pipeline = PayRiskFeaturePipeline(
            db_path=resolved_db,
            policy_path=policy_path,
            sample_dir=sample_dir,
        )
        self.pipeline.ensure_sample_contracts()

    def dispatch(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Pure HTTP dispatcher testable without binding sockets."""
        verb = method.upper().strip()
        parsed = urlparse(path)
        route = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        body = payload if isinstance(payload, dict) else {}

        try:
            if verb == "GET" and route == "/healthz":
                active = self.pipeline.contracts.list_contracts(status="ACTIVE")
                return 200, {
                    "status": "ok",
                    "service": "pay_risk_features",
                    "version": __version__,
                    "journal_mode": self.pipeline.db.journal_mode(),
                    "active_versions": [c.schema_version for c in active],
                }

            if verb == "GET" and route == "/routes":
                return 200, {"routes": list(ROUTE_CATALOG)}

            if verb == "GET" and route == "/api/contracts":
                status_filter = query.get("status", [None])[0]
                items = [
                    c.to_dict()
                    for c in self.pipeline.contracts.list_contracts(status=status_filter)
                ]
                return 200, {"count": len(items), "contracts": items}

            if verb == "POST" and route == "/api/contracts":
                record = self.pipeline.contracts.register_contract(body)
                return 201, {"contract": record.to_dict()}

            if verb == "POST" and route == "/api/contracts/activate":
                contract_id = str(body.get("contract_id", "")).strip()
                if not contract_id:
                    return 400, {"error": "contract_id is required"}
                expected_rev = int(body.get("expected_revision", 0))
                record = self.pipeline.contracts.update_contract(
                    contract_id=contract_id,
                    expected_revision=expected_rev,
                    effective_start_ts=body.get("effective_start_ts"),
                    effective_end_ts=body.get("effective_end_ts"),
                    status=body.get("status", "ACTIVE"),
                    feature_specs=body.get("feature_specs"),
                    mapping_rules=body.get("mapping_rules"),
                )
                return 200, {"contract": record.to_dict()}

            if verb == "POST" and route == "/api/contracts/withdraw":
                required = ("withdrawal_id", "request_id", "contract_id", "expected_revision", "fallback_schema_version")
                missing = [key for key in required if not body.get(key)]
                if missing:
                    return 400, {"error": "missing_fields", "detail": f"required: {', '.join(missing)}"}
                event = self.pipeline.emergency_withdraw_contract(body)
                return 200, {"withdrawal": event}

            if verb == "GET" and route == "/api/withdrawals":
                events = [item.to_dict() for item in self.pipeline.withdrawal_comp.list_withdrawals()]
                return 200, {"count": len(events), "withdrawals": events}

            if verb == "POST" and route == "/api/delivery/ack":
                batch_id = str(body.get("batch_id", "")).strip()
                event_ids = body.get("event_ids")
                if not batch_id or not isinstance(event_ids, list) or not event_ids:
                    return 400, {"error": "batch_id and non-empty event_ids are required"}
                self.pipeline.acknowledge_batch_delivery(batch_id, [str(x) for x in event_ids])
                return 200, {"acknowledged": True, "batch_id": batch_id, "event_count": len(event_ids)}

            if verb == "POST" and route == "/api/compensation/run":
                withdrawal_id = str(body.get("withdrawal_id", "")).strip()
                if not withdrawal_id:
                    return 400, {"error": "withdrawal_id is required"}
                batch_id = str(body.get("batch_id", "")).strip() or None
                result = self.pipeline.run_withdrawal_compensation(withdrawal_id, batch_id=batch_id)
                result["trace_digest"] = self.pipeline.compensation_trace_digest(withdrawal_id)
                return 200, {"compensation": result}

            if verb == "GET" and route == "/api/compensation/entries":
                withdrawal_id = query.get("withdrawal_id", [None])[0]
                batch_id = query.get("batch_id", [None])[0]
                entries = self.pipeline.withdrawal_comp.list_compensation_entries(
                    withdrawal_id=withdrawal_id,
                    batch_id=batch_id,
                )
                return 200, {
                    "count": len(entries),
                    "entries": [entry.to_dict() for entry in entries],
                }

            if verb == "GET" and route == "/api/drift":
                schema_version = query.get("schema_version", [None])[0]
                if schema_version:
                    flag = self.pipeline.drift.get_drift_flag(schema_version)
                    return 200, {"schema_version": schema_version, "flag": flag.to_dict() if flag else None}
                flags = {}
                for contract in self.pipeline.contracts.list_contracts():
                    flag = self.pipeline.drift.get_drift_flag(contract.schema_version)
                    if flag is not None:
                        flags[contract.schema_version] = flag.to_dict()
                return 200, {"flags": flags}

            if verb == "POST" and route == "/api/features/assemble":
                events = body.get("events")
                if not isinstance(events, list) or not events:
                    return 400, {"error": "events must be a non-empty list"}
                batch_id = str(body.get("batch_id", "api_batch_default"))
                pad_size = int(body.get("pad_to_batch_size", 6))
                result = self.pipeline.process_batch(
                    batch_id=batch_id,
                    events=events,
                    pad_to_batch_size=pad_size,
                )
                return 200, result

            if verb == "POST" and route == "/api/features/degraded-drill":
                export_path = body.get("export_path")
                result = self.pipeline.run_degraded_drill(export_path=export_path)
                return 200, result

            if verb == "GET" and route == "/api/ledger":
                limit = int(query.get("limit", ["50"])[0])
                batches = [b.to_dict() for b in self.pipeline.ledger.list_batches(limit=limit)]
                return 200, {
                    "overview": self.pipeline.ledger.aggregate_overview(),
                    "batches": batches,
                }

            if verb == "POST" and route == "/api/ledger/export":
                default_export = self.pipeline.db_path.parent / "compat_ledger_export.json"
                export_path = Path(str(body.get("export_path") or default_export))
                report = self.pipeline.ledger.export_ledger_json(export_path)
                return 200, {"export": report.to_dict()}

            return 404, {"error": f"Route not found: {verb} {route}"}

        except SchemaWindowOverlapError as exc:
            return 409, {
                "error": "schema_window_overlap",
                "conflicting_version": exc.conflicting_version,
                "detail": str(exc),
            }
        except OptimisticLockConflictError as exc:
            return 409, {
                "error": "optimistic_lock_conflict",
                "contract_id": exc.contract_id,
                "expected_revision": exc.expected_revision,
                "actual_revision": exc.actual_revision,
                "detail": str(exc),
            }
        except WithdrawnContractError as exc:
            return 409, {
                "error": "contract_withdrawn",
                "contract_id": exc.contract_id,
                "schema_version": exc.schema_version,
                "detail": str(exc),
            }
        except (InvalidFallbackContractError, WithdrawalCompensationError) as exc:
            return 409, {"error": type(exc).__name__, "detail": str(exc)}
        except WithdrawalNotFoundError as exc:
            return 404, {"error": "withdrawal_not_found", "detail": str(exc)}
        except (ValueError, KeyError, LookupError, ReconciliationIntegrityError) as exc:
            return 400, {"error": type(exc).__name__, "detail": str(exc)}


_DEFAULT_APP: PayRiskApiApp | None = None


def dispatch(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    app: PayRiskApiApp | None = None,
) -> tuple[int, dict[str, Any]]:
    """Module-level pure HTTP dispatch helper."""
    global _DEFAULT_APP
    if app is not None:
        return app.dispatch(method, path, payload)
    if _DEFAULT_APP is None:
        _DEFAULT_APP = PayRiskApiApp()
    return _DEFAULT_APP.dispatch(method, path, payload)


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    app: PayRiskApiApp | None = None,
) -> ThreadingHTTPServer:
    resolved_app = app or PayRiskApiApp()

    class RequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:  # noqa: N802
            status, result = resolved_app.dispatch("GET", self.path, None)
            self._send_json(status, result)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed_body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
            except json.JSONDecodeError as exc:
                self._send_json(400, {"error": "invalid_json", "detail": str(exc)})
                return
            status, result = resolved_app.dispatch("POST", self.path, parsed_body)
            self._send_json(status, result)

        def log_message(self, format_str: str, *args: Any) -> None:
            return

    return ThreadingHTTPServer((host, port), RequestHandler)


def main() -> None:
    host = os.environ.get("PAY_RISK_HOST", "0.0.0.0")
    port = int(os.environ.get("PAY_RISK_PORT", "8000"))
    server = create_http_server(host=host, port=port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
