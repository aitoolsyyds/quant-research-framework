"""Join two frozen 2023 option cases against current local authority and original CLI readbacks."""
from collections import Counter
from contextlib import closing
import csv
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import TextIOWrapper
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
ASSETS = HERE.parent
LANES = ASSETS.parent
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = PORTAL / "local"
R4 = LANES / "research/wave4/moderator_recheck"
W7 = LANES / "execution/wave7"
W13 = ASSETS / "wave13/moderator_recheck_1432"
SPX, SPY = "OSI:SPX   230915C04490000", "OSI:SPY   230915C00440000"
IDS = (SPX, SPY, "5600384971ede3dd2fddd59458d093164e36ccbab55d54f038d9ef96b1171c3a",
       "e82027df5212f8e0849a71b74ce3a0a92ced923bfa70e9ed5f46f2b3174750f8")
REGISTRY = PORTAL / "domains/user_config/option_research_packets.json"
SOURCE_REGISTRY = PORTAL / "domains/historical_performance/asset_research_sources.json"
REFS = {
    "spx_previous": ASSETS / "wave_spx_actual_set_receipt/RESULT.json",
    "spy_previous": ASSETS / "wave_spy_actual_delivery_receipt/RESULT.json",
    "physical_candidate": ASSETS / "spy_physical_approved_receipt_candidate/RESULT.json",
    "physical_portal_canonical": ASSETS / "spy_physical_terminal_portal_candidate/MODERATOR_CANONICAL_READBACK.json",
    "research_packet": R4 / "evidence.json", "original_ledger": R4 / "option_research.sqlite3",
    "original_spx_book": R4 / "spx_post_retry_readback.json", "original_spy_book": R4 / "spy_pending_after_reopen.json",
    "spy_contract_packet": W13 / "contract_and_source.json",
    "quote_file": LANES / "research/wave2/sources/cboe_eod_sample.download",
    "settlement_file": LANES / "research/wave4/sources/SET_History.csv",
    "settlement_standard_table": ASSETS / "wave_spx_actual_set_receipt/PUBLIC_STANDARD_2023_READBACK.json",
    "quote_intake": LANES / "research/wave3/run/option_quote_intake.json",
    "archive_to_04": LANES / "research/wave30/handoff_requirements.json",
    "canonical_03": PORTAL / "domains/user_config/replay.py",
    "canonical_03_option": PORTAL / "domains/user_config/option_research.py",
    "canonical_04": PORTAL / "domains/historical_performance/admitted.py",
    "canonical_04_preview": PORTAL / "domains/historical_performance/asset_research.py",
    "native_physical": W7 / "physical_expiry.py",
    "normal_cash_approvals": REGISTRY, "normal_historical_approvals": REGISTRY.with_name("research_packets.json"),
    "asset_previews": SOURCE_REGISTRY,
}


def require(ok, problem):
    if not ok:
        raise ValueError(problem)


def digest(path):
    raw = path.read_bytes()
    return {"path": str(path.relative_to(PROJECT)), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def doc(path):
    return json.loads(path.read_bytes())


def local_inbox():
    found = {}
    for db, table, group in [(LOCAL / "policies.sqlite3", "portal_records", "kind"),
                             (LOCAL / "data_support/quote_batches.sqlite3", "portal_records", "kind"),
                             (LOCAL / "opportunities.sqlite3", "opportunity_version", "scope")]:
        require(not db.with_name(db.name + "-wal").exists(), "CANONICAL_SQLITE_OBSERVATION_HAS_UNCHECKED_WAL")
        initial = digest(db)
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro&immutable=1", uri=True)) as connection:
            connection.execute("PRAGMA query_only=ON")
            kinds = dict(connection.execute(f"select {group}, count(*) from {table} group by {group}"))
            exact = {k: connection.execute(f"select count(*) from {table} where instr(body,?)>0", (k,)).fetchone()[0]
                     for k in IDS}
        require(digest(db) == initial, "CANONICAL_LOCAL_DATABASE_CHANGED_DURING_READ")
        found[db.name] = {"source": initial, "groups": kinds, "exact_contract_or_event_matches": exact}
    optional = {name: (LOCAL / name).exists() for name in ("admitted_history.sqlite3", "asset_research_preview.sqlite3")}
    return found | {"other_local_files_observed": optional}


def source_scan():
    dirs = [PROJECT / "03_风控与交易执行", PROJECT / "04_绩效评估与改进", PORTAL / "domains",
            ASSETS, LANES / "execution", LANES / "research", LANES.parent / "V1.2中控联调"]
    tags = [*IDS, "230915C04490000", "230915C00440000", "2023-09-15,4491.72"]
    globs = ["*.json", "*.jsonl", "*.csv", "!**/mirror/**", "!**/synthetic_mirror/**", "!**/base/**", "!**/overlay/**",
             "!**/option_original_settlement_join_candidate/**"]
    args = ["/usr/bin/env", "rg", "-l", "-0", "-F", "--no-ignore", "--max-filesize", "12M"]
    for item in tags:
        args += ["-e", item]
    for pat in globs:
        args += ["-g", pat]
    found = subprocess.run([*args, *(str(d) for d in dirs)], check=False, capture_output=True, timeout=60)
    require(found.returncode in (0, 1), "BOUNDED_LOCAL_SEARCH_FAILED:" + found.stderr.decode(errors="replace"))
    roots = {}
    roles = Counter()
    for p in sorted(set(Path(x.decode()) for x in found.stdout.split(b"\0") if x)):
        file_ref = digest(p)
        value = roots.setdefault(file_ref["sha256"], {"paths": [], "bytes": file_ref["bytes"], "record_kinds": []})
        value["paths"].append(file_ref["path"])
        if len(value["paths"]) > 1 or p.suffix != ".json":
            continue
        try:
            obj = doc(p)
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if isinstance(obj, dict):
            kinds = [obj.get(k) for k in ("schema", "kind", "scope", "source_class") if isinstance(obj.get(k), str)]
            value["record_kinds"] = kinds
            roles.update(kinds)
            value["looks_like_managed_packet_or_receipt"] = any(k in {
                "03.managed_cash_option_packet.v1", "03.managed_cash_option_evidence.v1", "historical_project_intake"}
                for k in kinds)
            evidence = obj.get("actual_account_evidence") or obj.get("native_evidence")
            if isinstance(evidence, dict):
                value["populated_primary_fields"] = sorted(k for k, v in evidence.items() if v not in (None, "", False))
    claimed = [entry for entry in roots.values() if entry.get("looks_like_managed_packet_or_receipt")
               or entry.get("populated_primary_fields")]
    return {"scope": [str(d.relative_to(PROJECT)) for d in dirs], "exact_search_terms": tags, "globs": globs,
            "max_file_bytes_rg": "12M", "matching_files": sum(len(v["paths"]) for v in roots.values()),
            "unique_matching_content": len(roots), "root_record_kinds": dict(roles),
            "claimed_formal_or_populated_primary_candidates": claimed,
            "matching_documents_by_sha256": roots}


def sources():
    evidence = doc(REFS["research_packet"])["cases"]
    a, b = evidence["spx"], evidence["spy"]
    require(a["instrument_id"] == SPX and b["instrument_id"] == SPY, "EXACT_ORIGINAL_CONTRACT_PACKET_DRIFT")
    with ZipFile(REFS["quote_file"]) as archive:
        note = archive.read("OptionEOD_Sample_ReadMe.txt")
        require(b"demonstration purposes only" in note, "CBOE_RESEARCH_RIGHTS_CHANGED")
        hits = {"SPX": [], "SPY": []}
        for name in archive.namelist():
            if not name.endswith(".csv"):
                continue
            with archive.open(name) as stream:
                for row in csv.DictReader(TextIOWrapper(stream, encoding="utf-8-sig")):
                    root = row.get("root")
                    if root not in hits or (row["quote_date"], row["expiration"], row["option_type"]) != ("2023-08-25", "2023-09-15", "C"):
                        continue
                    if Decimal(row["strike"]) == Decimal(4490 if root == "SPX" else 440):
                        hits[root].append({"member": name, **{k: row[k] for k in ("bid_1545", "ask_1545", "bid_size_1545", "ask_size_1545")}})
    for root, packet in (("SPX", a), ("SPY", b)):
        h = hits[root]
        q = packet["quote"]
        require(len(h) == 2 and len({r["member"] for r in h}) == 2 and all(
            (Decimal(r["bid_1545"]), Decimal(r["ask_1545"]), int(r["bid_size_1545"]), int(r["ask_size_1545"]))
            == (Decimal(q["bid"]), Decimal(q["ask"]), q["bid_size_contracts"], q["ask_size_contracts"]) for r in h),
            "EXACT_CBOE_PUBLIC_DEMO_ROWS_DRIFT")
    with REFS["settlement_file"].open(newline="", encoding="utf-8-sig") as stream:
        table = csv.DictReader(stream)
        fields = table.fieldnames
        value, = [row for row in table if row["DATE"] in ("2023-09-15", "09/15/2023", "9/15/2023")]
    require(Decimal(value["SET"]) == Decimal("4491.72") and a["cash_settlement_reference"]["historical_publication_at_utc"] is None,
            "CBOE_SET_DATE_OR_PUBLICATION_PROVENANCE_CHANGED")
    return {"demonstration_nbbo_rows": hits, "SPX_SET_daily_fields": fields, "SPX_SET_row": value,
            "SPY_approved_underlier_reference": b["expiry_underlier_reference"],
            "SPY_underlier_archive_project_receipt": doc(REFS["spy_previous"])["local_evidence"]["licensed_underlying_archive_project_receipt_utc"]}


def probes():
    old_path = ASSETS / "wave13/verify_spy_physical.py"
    spec = spec_from_file_location("_prior_original_spy_replay", old_path)
    helper = module_from_spec(spec)
    spec.loader.exec_module(helper)
    with TemporaryDirectory(dir=HERE, prefix="readonly-receipts-") as temp:
        folder = Path(temp)
        mirror, original_source_hashes = helper.mirror(folder)
        state = folder / "isolated_03_04"
        state.mkdir()
        db = state / "policies.sqlite3"
        sys.path.insert(0, str(PORTAL))
        from domains.user_config.store import SimulationPolicies
        SimulationPolicies(db).initialize()
        audit = []

        def invoke(name, args, *, reason=None, cwd=PORTAL):
            command = [str(arg) for arg in args]
            proc = subprocess.run([sys.executable, "-B", *command], cwd=cwd, capture_output=True, text=True, timeout=30)
            want = 0 if reason is None else 2
            require(proc.returncode == want and not proc.stderr, (name, proc.returncode, proc.stdout, proc.stderr))
            body = json.loads(proc.stdout)
            if reason is not None:
                require(body["reason"] == reason, (name, body))
            audit.append({"name": name, "exit": proc.returncode,
                          "args": [a.replace(str(folder), "<private>").replace(str(PROJECT), "<project>") for a in command],
                          "native_reason_or_status": body.get("reason", body.get("status", "READ_OK")),
                          **({"evidence": body["evidence"]} if "evidence" in body and reason else {})})
            return body

        baseline = digest(db)
        closed = {}
        for name, expected_reason, policy, packet, seq in (
            ("spx", "OPTION_HISTORICAL_PACKET_NOT_APPROVED", "cash_option", REFS["research_packet"], 4),
            ("spy", "HISTORICAL_PACKET_NOT_APPROVED", "value", REFS["spy_contract_packet"], 3),
        ):
            cloned_archive = mirror / helper.ACCEPTED / "option_research.sqlite3"
            legacy = invoke(name + "_03_read_frozen_research_book", (mirror / helper.R4 / "option_replay.py", cloned_archive,
                                                                      name, "snapshot"), cwd=mirror)
            require(legacy == doc(REFS[f"original_{name}_book"]), "FROZEN_REOPENED_BOOK_DRIFT:" + name)
            last = legacy["events"][-1]
            require(last["ledger_id"] == IDS[2 if name == "spx" else 3] and last["event_seq"] == seq
                    and all(value is None for event in legacy["events"] for value in event["native_evidence"].values()),
                    "ORIGINAL_ACCOUNT_POSITION_OR_DELIVERY_PROVENANCE_CHANGED")
            closed[name] = {"scope": legacy["scope"], "event": last["kind"], "event_upper": seq, "ledger_id": last["ledger_id"],
                            "cash_usd": legacy["cash_usd"], "nav_usd": legacy["nav_usd"],
                            "unresolved_expiries": legacy["unresolved_expiries"], "native_evidence": last["native_evidence"],
                            "original_event_detail": last["detail"]}
            invoke(name + "_03_admission", ("-m", "domains.user_config.replay", "--policy-db", db, "start", "--policy-scope", policy,
                                            "--packet", packet, "--packet-sha256", digest(packet)["sha256"]), reason=expected_reason)
            invoke(name + "_04_admitted_publish", ("-m", "domains.historical_performance.admitted", "--state-dir", state, "publish",
                                                   "--source-run-id", last["ledger_id"], "--event-upper-seq", str(seq),
                                                   "--experiment-id", "original-" + name + "-option", "--policy-scope", policy),
                   reason="ADMITTED_RUN_UNKNOWN")
        physical = mirror / helper.PHYS
        phys_db = physical / "isolated_physical.sqlite3"
        prefix = (physical / "physical_expiry.py", "--db", phys_db, "historical-reference")
        opening = invoke("spy_03_original_physical_bind", (*prefix, "init"), cwd=mirror)["event"]
        inquiry = invoke("spy_03_original_local_inquiry", (*prefix, "advance", "--event", W13/"delivery_inquiry_request.json"), cwd=mirror)["event"]
        require(inquiry["detail"]["broker_lookup_observed"] is False, "LOCAL_INQUIRY_WAS_NOT_LOCAL")
        check_before = digest(phys_db)
        for label in ("exercise_confirmed", "do_not_exercise", "deliver_shares"):
            invoke("spy_03_" + label, (*prefix, "advance", "--event", W13/(label+"_request.json")),
                   reason="ACCOUNT_PRIMARY_EVIDENCE_MISSING", cwd=mirror)
            require(digest(phys_db) == check_before, "REJECTED_SPY_DISPOSITION_MUTATED_PRIVATE_BOOK")
        end = invoke("spy_03_read_same_unresolved_book", (*prefix, "history"), cwd=mirror)["latest"]
        require(opening["state"] == end["state"] and end["state"]["unresolved_contracts"] == 1, "SPY_PENDING_STATE_DRIFT")
        invoke("spy_04_preview_publish", ("-m", "domains.historical_performance.asset_research", "--state-dir", state,
                                       "publish-preview", "--case", "spy-physical"), reason="PHYSICAL_EXPIRY_UNRESOLVED")
        require(digest(db) == baseline, "FAILED_ADMISSIONS_MUTATED_PRIVATE_CANONICAL_POLICY_OR_ADMISSIONS")
        for relative, original_hash in original_source_hashes.items():
            require(digest(PROJECT / relative)["sha256"] == original_hash, "SHARED_ORIGINAL_WAVE7_SOURCE_CHANGED")
    return {"cli_calls": audit, "original_book_boundaries": closed, "spy_pending_account": end["state"],
            "original_physical_local_inquiry": inquiry["detail"], "isolated_formal_rows_added": 0}


def main():
    before = {name: digest(path) for name, path in REFS.items()}
    cash = doc(REGISTRY)
    general = doc(REFS["normal_historical_approvals"])
    published = doc(SOURCE_REGISTRY)["sources"]
    fixture = doc(REFS["physical_candidate"])
    require(cash["schema"] == "03.managed_cash_option_registry.v1" and cash["packets"] == {}
            and all(all(x["packet"]["sha256"] != before[name]["sha256"] for name in ("research_packet", "spy_contract_packet"))
                    for x in general["packets"].values()) and fixture["actual_account_authority"] is None
            and fixture["original_2023_account_outcome_still_unresolved"] is True, "CANONICAL_REGISTRATION_CHANGED_REVIEW_BEFORE_PROBING")
    require(published["spx-cash"]["instrument_id"] == SPX and published["spy-physical"]["instrument_id"] == SPY,
            "EXACT_RESEARCH_REGISTERED_CHAIN_MOVED")
    records = source_scan()
    native = local_inbox()
    primary = sources()
    checked = probes()
    require(all(digest(path) == before[name] for name, path in REFS.items()), "PROBE_CHANGED_CANONICAL_OR_HISTORICAL_SOURCE")
    output = {"status": "ORIGINAL_OPTION_ADMISSION_AND_SAME_ACCOUNT_SETTLEMENT_EVIDENCE_INCOMPLETE",
              "canonical": {"cash_option_approved_packets": len(cash["packets"]), "generic_packet_candidates_for_these_cases": 0,
                            "portfolio_local_state": native, "research_registrations": {k: published[k]["source_scope"] for k in ("spx-cash", "spy-physical")}},
              "observed_local_market_sources": primary, "local_scan": records, "original_cli": checked,
              "source_pins": before, "external_pulls": 0, "shared_ledger_writes": 0}
    return output


if __name__ == "__main__":
    require(sys.argv[1:] == ["verify"], "READ_ONLY_PROJECT_AUDIT_AND_PRIVATE_DB_ONLY")
    print(json.dumps(main(), ensure_ascii=False, indent=2))
