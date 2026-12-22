"""Redacted presentation of the verified local close observation, without a report publisher."""
from datetime import date, datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

from .worker_status import clock


API = "/api/research-close-observation"
SESSION_DATE = "2026-12-07"
SESSION_LABEL = "已核查的现行日终"
ROOT = Path(__file__).resolve().parents[2]
ARCHIVE = ROOT.parent / "项目地图/V1.2并行分派/portal/moderator_live_source_20261208"
RECEIPT_SHA = "e16bf3d07f9491b1eb68d15beb124ad7ae6a17f28bc47db2cb01d8146e866f81"
READBACK_SHA = "b951fcd1e26d91f9c6db6d9458458aa62f1ea2dd2b5e17ecdb7f9a0a9f5992cf"
RUNS = ROOT / "domains/user_config/managed_close_registry.json"
REPORT_SOURCES = ROOT / "domains/historical_performance/managed_close_sources.json"


class ObservationError(ValueError):
    def __init__(self, status, code):
        self.status = status
        super().__init__(code)


def verified(path, digest):
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    return json.loads(raw)


def view(day, reported_at):
    if day != SESSION_DATE:
        raise ObservationError(404, "CURRENT_CLOSE_OBSERVATION_NOT_FOUND")
    at = clock(reported_at)
    if at > clock(datetime.now(timezone.utc).isoformat()):
        raise ObservationError(400, "CURRENT_CLOSE_OBSERVATION_FUTURE_CUTOFF")
    receipt = verified(ARCHIVE / "RECEIPT.json", RECEIPT_SHA)
    received = clock(receipt["response_received_at"])
    if at < received:
        raise ObservationError(404, "CURRENT_CLOSE_RECEIPT_NOT_YET_AVAILABLE")
    dates = [date.fromisoformat(row[1]).isoformat() for row in receipt["present_instruments_with_dates"]]
    if (receipt["status"] != "RECEIVED_FULL_PROBE" or receipt["orders"] != 0
            or receipt["rows_received"] != len(dates) or not dates.count(day)):
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    outcome = {
        "schema": "portal.current-close-observation.v1",
        "date": day, "reported_at": at,
        "quotes": {"status": "received", "received_at": received, "row_count": len(dates),
                   "session_row_count": dates.count(day), "session_count": len(set(dates)),
                   "provider_publication_known": receipt["provider_first_published_at"] is not None},
        "verified_close": None,
        "notifications": {"local_report_delivery": "unverified", "external_delivery": "disabled_in_portal"},
    }
    readback = verified(ARCHIVE / "readback/MANAGED_CLOSE_SOURCE_READBACK.json", READBACK_SHA)
    checked_at = clock(readback["at"])
    if at < checked_at:
        return outcome
    if (readback["source_receipt"]["sha256"] != RECEIPT_SHA
            or clock(readback["actual_local_response_at"]) != received
            or readback["trading_day_close_utc"][:10] != day
            or readback["native_current_close_refusal"]["reason"] != "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"
            or readback["approved_current_run_count"] != 0 or readback["formal_reports"] != 0
            or readback["native_exit"] != 2):
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    run_bytes = RUNS.read_bytes()
    report_bytes = REPORT_SOURCES.read_bytes()
    if (sha256(run_bytes).hexdigest() != readback["current_03_policy_registry"]["sha256"]
            or sha256(report_bytes).hexdigest() != readback["current_04_source_registry"]["sha256"]):
        outcome["verification_changed"] = True
        return outcome
    if json.loads(run_bytes)["runs"] or json.loads(report_bytes)["current_sources"]:
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    outcome["verified_close"] = {
        "observed_at": checked_at, "market_close_at": clock(readback["trading_day_close_utc"]),
        "run_status": "no_approved_run", "report_status": "no_publishable_report",
    }
    outcome["notifications"]["local_report_delivery"] = "no_report_to_deliver"
    return outcome


def get(handler, url):
    from domains.user_config.routes import parse_query

    if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
        return handler.send_json(400, {"error": "INVALID_HOST"})
    try:
        fields = parse_query(url.query, {"date", "reported_at"})
        if set(fields) != {"date", "reported_at"} or date.fromisoformat(fields["date"]).isoformat() != fields["date"]:
            raise ValueError
        result = view(fields["date"], fields["reported_at"])
    except ObservationError as error:
        return handler.send_json(error.status, {"error": str(error)})
    except (OSError, KeyError, TypeError):
        return handler.send_json(503, {"error": "CURRENT_CLOSE_OBSERVATION_UNAVAILABLE"})
    except (ValueError, OverflowError):
        return handler.send_json(400, {"error": "INVALID_CURRENT_CLOSE_OBSERVATION_QUERY"})
    return handler.send_json(200, result)
