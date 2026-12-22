"""Inventory authorized, readable 01–03 evidence and replay two research-only ledgers."""
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0] = [str(ENGINE), str(HERE.parent)]
import judgment_target
from domains.data_support import close_batches, managed_open_market
from domains.historical_performance import feedback, research_registration
from domains.opportunities import managed_open_evidence, store as opportunities
from domains.user_config import etf_research, managed_close, managed_open_sources, managed_opening, option_research, replay


def check(value, reason):
    if not value:
        raise RuntimeError(reason)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def refusal(action, wanted):
    try:
        action()
    except ValueError as error:
        check(str(error) == wanted, str(error))
        return str(error)
    raise RuntimeError(f"expected refusal {wanted}")


def run(script, *args):
    proc = subprocess.run([sys.executable, "-B", str(script), *map(str, args)], cwd=PROJECT,
                          check=False, text=True, capture_output=True, timeout=30)
    return {"exit_code": proc.returncode, "stderr": proc.stderr.strip(),
            "result": json.loads(proc.stdout) if proc.stdout.strip() else None}


def packet_replays():
    packets = {}
    targets = {}
    for sha, entry in read(replay.CATALOG)["packets"].items():
        path = PROJECT / entry["packet"]["path"]
        scopes = entry["policy_scopes"]
        replies = [replay.approved_packet(path, sha, scope) for scope in scopes]
        packet, origin = replies[0]
        check(all(body == packet for body, _ in replies), "packet differs across approved scopes")
        events = replay.engine.events_for(packet)
        versions = feedback.target_versions(packet, {"config": packet["config"], "events": events})
        bindings = []
        for period, version in zip(packet["periods"], versions, strict=True):
            envelope = period["target"]
            binding = envelope["target"]["execution_binding"]
            seats = [row["security_id"] for row in envelope["target"]["positions"]]
            targets[envelope["target_id"]] = {"decision_at": version["decision_at"], "seats": seats}
            bindings.append({**version, "open_at": period["open_at"], "seats": len(seats),
                             "execution_binding": binding})
        packets[entry["experiment_id"]] = {"packet_path": str(path), "packet_sha256": sha, "scopes": scopes,
                                           "purpose": origin["purpose"], "model_price_basis": packet["config"]["price_basis"],
                                           "book_event_kinds": dict(Counter(row["kind"] for row in events)),
                                           "last_event_ledger_id": events[-1]["ledger_id"],
                                           "ledger_source_run_id": origin["source_run_id"], "target_batches": bindings}
    return packets, targets


def registrations(targets):
    result = []
    for case_id, (location, sha, _) in research_registration.CASE_BINDINGS.items():
        path = PROJECT / location
        case = read(path)
        card = case["card"]
        target_id = (case["parent"]["original_02_target_id"] if "parent" in case
                     else case["originating_02_research_target"]["target_id"])
        report = research_registration.verify_registration(case_id, card["card_id"], target_id)
        security = report["score_security_id"]
        result.append({"case_id": case_id, "case_path": location, "case_sha256": sha, "security": security,
                       "as_of": report["decision_at"], "material_archived_at": report["source_archived_at"],
                       "historical_project_received_at": report["historical_project_ingestion_at"],
                       "same_02_target_and_security_in_03_approved_factor_packet": security in targets.get(target_id, {}).get("seats", ()),
                       "03_approved_factor_targets_with_same_security_and_clock": [
                           target for target, batch in targets.items() if security in batch["seats"] and
                           datetime.fromisoformat(batch["decision_at"]) == datetime.fromisoformat(report["decision_at"])],
                       "factor_target_id": target_id, "eligibility": report["analysis_eligibility"],
                       "analysis_target": report["analysis_target"], "order_target": report["order_target"]})
    return result


def opportunity_inventory(path):
    with closing(opportunities.connect(path, "ro")) as db:
        db.execute("PRAGMA query_only=ON")
        rows = db.execute("SELECT * FROM opportunity_version ORDER BY scope,key,decision_time").fetchall()
    records = []
    for row in rows:
        full = opportunities.verified_row(row)
        card = full["card"]
        records.append({"storage_scope": row["scope"], "key": row["key"], "decision": card["decision"],
                        "decision_at": row["decision_time"], "first_portal_import_at": row["imported_at"],
                        "execution_eligible": card.get("execution_eligible"), "order_target": card.get("order_target")})
    history_at_original_cut = {}
    for name in ("citi-value", "macys-value", "macys-short_term", "nvda-short_term"):
        decision = next(row["decision_at"] for row in records if row["key"] == name)
        matched = opportunities.read_opportunities(path, scope="historical", as_of=decision, known_as_of=decision, key=name)
        history_at_original_cut[name] = {"as_of": decision, "visible_rows_at_both_clocks": len(matched["items"])}
    return records, history_at_original_cut


def main():
    path = managed_opening.LOCAL_STATE / "opportunities.sqlite3"
    close_state = managed_opening.LOCAL_STATE / "data_support"
    registry = managed_close.registry()
    records, historical_lookup = opportunity_inventory(path)
    current = managed_open_evidence.audit_current()
    packets, targets = packet_replays()
    registered = registrations(targets)
    selected = LANES / "selection/selection.py"
    paper = replay.NATIVE / "paper_ledger.py"
    reject = {}
    with TemporaryDirectory(prefix="negative-", dir=HERE) as scratch:
        scratch = Path(scratch)
        for name in ("citi", "macys_short"):
            wrap = LANES / "selection/wave25/original_card_wrappers" / f"{name}.json"
            prior = run(selected, "--judgment-card", wrap, "--admission-id", "historical-scope-probe")
            check(prior["exit_code"] == 2 and prior["result"]["reason"] == "ANNOTATION_OR_UNQUALIFIED_CARD", (name, prior))
            result_file = scratch / f"{name}.json"
            result_file.write_text(json.dumps(prior["result"]))
            db = scratch / "should_not_exist.sqlite3"
            final = run(paper, "--db", db, "submit", "--target", result_file)
            check(final["exit_code"] == 2 and final["stderr"] == "NO_TARGET" and not db.exists(), (name, final))
            reject[name] = {"02_cli": prior, "03_cli": final, "03_sqlite_created": db.exists()}
    valuation = close_batches.valuation_marks(close_state, day="2026-12-07", as_of="2026-12-08T06:26:31.095147Z")
    missing_approval = refusal(lambda: managed_open_sources.run_approval(managed_opening.LOCAL_STATE, "0" * 64),
                               "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
    missing_open = refusal(lambda: managed_open_market.feed_authority(close_batches.authority(), {}),
                           "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    earliest_open, closes = managed_open_sources.session_times(registry["calendar"], "2026-12-09")
    clock = datetime.now(timezone.utc).isoformat()
    report = {"status": "NO_AUTHORIZED_COMPLETE_HISTORICAL_01_02_03_CHAIN_IN_CHECKED_NATIVE_AUTHORITIES",
              "verified_at": clock, "historical_02_judgment_admissions": len(judgment_target.HISTORICAL_ADMISSIONS),
              "01_inventory": records, "01_business_cutoff_readback": historical_lookup,
              "02_registered_research_annotations": registered, "03_authorized_historical_packet_replays": packets,
              "native_refusals": reject,
              "separate_catalog_packet_counts": {"ETF": len(read(etf_research.CATALOG)["packets"]),
                                                 "OPTION": len(read(option_research.CATALOG)["packets"])},
              "current": {"01": current, "03_authorized_runs": len(registry["runs"]), "native_03": missing_approval,
                          "native_05_open_permission": missing_open, "valuation_visible_at_01_decision": valuation,
                          "next_exchange_planning_cut": {"session": "2026-12-09", "previous_close": closes["2026-12-08"],
                                                         "open": earliest_open},
                          "last_input_gate": "project receipt plus source-use and approval evidence are still required"},
              "protected_sources": {str(p.relative_to(PROJECT)): digest(p) for p in
                                    (replay.CATALOG, etf_research.CATALOG, option_research.CATALOG,
                                     managed_close.REGISTRY, close_batches.AUTHORITY,
                                     Path(judgment_target.__file__), selected, paper)},
              "official_business_writes": 0, "official_orders": 0}
    out = HERE / "RESULT.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(report["status"], clock, f"{len(registered)} annotations, {len(targets)} historical targets, {len(records)} 01 versions")


if __name__ == "__main__":
    main()
