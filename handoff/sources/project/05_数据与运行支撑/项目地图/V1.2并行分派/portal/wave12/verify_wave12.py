"""Read approved local research cases and replay the nearest 01→02 negative path."""
from collections import Counter
from contextlib import closing
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
MAP = HERE.parents[2]
RESEARCH = LANES / "research"
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
CONTROL = MAP / "V1.2中控联调/portal_canonical_acceptance/feedback_canonical_readback"
P1 = MAP / "V1.2_P1共用测试包_1.0.0"
SOURCE = RESEARCH / "run"
WAVE6 = RESEARCH / "wave6"
WAVE8 = RESEARCH / "wave8"
CITI = RESEARCH / "wave10"
CITI_PORTAL = RESEARCH / "wave11/run"
TARGET_CLI = PROJECT / "02_因子研究与量化选股/V1.2选股制作/build_p1_target.py"
DATA_SCOPE = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/DATA_HANDOFF.md"
DATA_TEMPLATE = PROJECT / ".agents/skills/claude-quant/templates/data_loader.py"
OPPORTUNITY = "/api/opportunities/macys-value"

sys.path[:0] = [str(PORTAL), str(HERE.parent), str(HERE.parent/"wave6"), str(RESEARCH)]
from domains.historical_performance import admitted, feedback
from domains.opportunities.store import read_opportunities
from domains.user_config import replay
from performance import instant, timestamp
from verify_wave6 import app, write


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def before(at):
    return timestamp((instant(at) - timedelta(microseconds=1)).isoformat())


def groups(db_path):
    if not db_path.is_file():
        return {}
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        return dict(db.execute("SELECT kind,COUNT(*) FROM portal_records GROUP BY kind"))


def get(port, route, *, as_html=False, **params):
    url = f"http://127.0.0.1:{port}{route}?{urlencode(params)}"
    try:
        response = urlopen(url, timeout=9)
    except HTTPError as error:
        response = error
    with response:
        return response.status, response.read().decode() if as_html else json.load(response)


class Commands:
    def __init__(self, out):
        self.out = out
        self.logs = []

    def run(self, key, args, *, expected=0, reason=None, cwd=PROJECT, is_json=True):
        process = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=20)
        self.logs.append({"name": key, "command": args, "cwd": str(cwd), "exit_code": process.returncode,
                          "stdout": process.stdout if (expected or not is_json) else None,
                          "stderr": process.stderr})
        assert process.returncode == expected, (key, process.stdout, process.stderr)
        value = json.loads(process.stdout) if is_json and process.stdout else None
        if reason:
            assert (value or {}).get("reason") == reason or (
                not value and process.stderr.strip().endswith("ValueError: " + reason)), key
        return value

    def script(self, key, file, *args, **assertions):
        return self.run(key, [sys.executable, "-B", str(file), *map(str, args)], **assertions)

    def feed(self, state, key, *args, **assertions):
        return self.run(key, [sys.executable, "-B", "-m", "domains.historical_performance.feedback",
                              "--state-dir", str(state), *args], cwd=PORTAL, **assertions)


def inventory(archive, citi, macys, nvda):
    known = timestamp(replay.now().isoformat())
    static = read_opportunities(archive/"opportunities.sqlite3", scope="historical", as_of=known, known_as_of=known)
    opportunities = []
    for row in static["items"]:
        card = row["card"]
        assert not card["execution_eligible"] and not row["can_create_execution_target"]
        opportunities.append({"key": row["key"], "symbol": card["symbol"], "instrument_id": card["instrument_id"],
                              "versions": len(row["timeline"]), "last_decision": card["decision"],
                              "executable": False, "source_artifact": row["source_artifact"]})
    assert {row["key"] for row in opportunities} >= {"macys-value", "macys-short_term", "nvda-short_term"}

    catalog = read(replay.CATALOG)
    factors = []
    for checksum, ref in catalog["packets"].items():
        scope = ref["policy_scopes"][0]
        packet, receipt = replay.approved_packet(PROJECT/ref["packet"]["path"], checksum, scope)
        versions = [period["target"]["target"]["execution_binding"]["judgment_version"] for period in packet["periods"]]
        assert receipt["historical_experiment_id"] == ref["experiment_id"] and all(value is None for value in versions)
        factors.append({"experiment_id": ref["experiment_id"], "original_03_research_run": ref["source_run_id"],
                        "ordered_target_ids": [p["target"]["target_id"] for p in packet["periods"]],
                        "originating_01_judgment_versions": versions})
    assert all(card["executable_quote_usd"] is None and card["order_target"] is None
               and not card["execution_eligible"] for card in citi["cards"].values())
    citi_candidate = read(CITI_PORTAL/"historical.json")
    citi_withdraw = read(CITI_PORTAL/"withdrawn.json")
    assert citi_candidate["source_card_id"] == citi["cards"]["initial"]["card_id"]
    assert not citi_candidate["can_create_execution_target"] and not citi_withdraw["can_create_execution_target"]
    citi_quote = read(CITI/"quote_gap.json")["requests"]
    assert all(citi_quote[key]["payload"] == [] for key in ("nyse_10-16-2024", "nyse_01-15-2025"))
    assert nvda["business_evidence"]["executable_quote_usd"] is None and not nvda["business_evidence"]["execution_eligible"]
    etf = read(RESEARCH/"wave3/RESULT.json")["business_evidence"]
    option = read(RESEARCH/"wave4/RESULT.json")["business"]
    assert etf["option"]["actual_fills"] is None and option["spy"]["actual_valuation_after_expiry"] is None

    return {
        "scope": "canonical historical opportunity store plus already captured research case outputs and approved 03 packet catalog",
        "canonical_opportunities": opportunities,
        "chosen": {"key":"macys-value", "why":"real P01 card is already loaded by canonical Portal and actual 02 annotation can be rerun on same versions",
                   "public_daily_open_usd":macys["result"]["preliminary"]["prices"]["daily_open_usd"]},
        "other_candidates": {
            "macys_short_term":{"basis":"actual native Portal short card", "blocking":"qualifying execution quote is missing; no target"},
            "nvda_short_term":{"basis":"actual native Portal short card", "blocking":"reported auction is retrospective; original venue event/time and eligible quote are missing"},
            "citigroup_value":{"basis":"reproduced 01 historical research card with isolated Portal candidate view",
                 "blocking":"next-session daily bar is retrospective; eligible venue quote and original 02 target binding unavailable",
                 "daily_open_usd":citi["valuation"]["next_session_open_reference_usd"],"citi_peer_jpm_role":"valuation comparator"},
            "portfolio_historical_research":{"entries":factors,
                 "blocking":"native 02→03 research targets each contain null judgment_version"},
            "SPY_SPX_research_cases":{"SPY_modeled_ETF_trades":etf["etf"]["modeled_trade_count"],
                 "SPY_option_sample":etf["option"]["series"],"SPX_research_option":option["spx"]["series"],
                 "blocking":"these documented valuation and simulation cases have no demonstrated 01 card to 02 target lineage"},
        }}


def run_upstream(out, cmd, phase, timing):
    received = {}
    file_bindings = {"value_initial": ("initial", timing["initial"]), "value_withdraw": ("preliminary", timing["withdraw"])}
    for label, (source_name, at) in file_bindings.items():
        inputs = SOURCE/"input.json"
        expected = read(inputs)["input_sha256"]
        pub = cmd.script(f"{phase}_05_{label}", RESEARCH/"real_handoff.py", "publish", inputs, "--expected-sha256", expected,
                         "--as-of", at, "--usage", "historical_research")
        assert pub == read(SOURCE/f"05_{source_name}.json")
        snapshot_path = out/f"{phase}_05_{label}.json"
        write(snapshot_path, pub)
        previous = received.get("value_initial")
        prior = (["--previous", previous["card_path"], "--previous-id", previous["card"]["card_id"]] if previous else [])
        outcome = cmd.script(f"{phase}_01_{label}", RESEARCH/"real_handoff.py", "judge", snapshot_path,
                             "--expected-sha256", pub["snapshot_sha256"], "--path", "value", *prior)
        assert outcome == read(SOURCE/f"01_{label}.json")
        card = outcome["card"]
        assert not card["execution_eligible"] and card["buy_price_cap"] is None
        card_path = out/f"{phase}_01_{label}.json"
        write(card_path, outcome)
        note = cmd.script(f"{phase}_02_{label}", RESEARCH/"receive_research_annotation.py", card_path, snapshot_path,
                          "--expected-card-id", card["card_id"], "--as-of", at, *prior)
        assert note == read(SOURCE/f"02_{label}.json")
        assert note["status"] == "ANNOTATION_ACCEPTED" and note["target_status"] == "NO_TARGET" and note["score_rows"] == []
        write(out/f"{phase}_02_{label}.json", note)
        assert cmd.script(f"{phase}_02_target_rejects_{label}", TARGET_CLI, "--card", card_path,
                          "--manifest-sha256", digest(P1/"manifest.json"), expected=1,
                          reason="UNSUPPORTED_CARD_SCOPE") is None
        received[label] = {"card": card, "annotation": note, "snapshot": pub, "card_path":card_path,
                           "snapshot_path":snapshot_path}
    init, withdrawal = received["value_initial"], received["value_withdraw"]
    assert init["card"]["decision"] == "candidate" and withdrawal["card"]["decision"] == "watch"
    assert withdrawal["annotation"]["research_change"]["supersedes"] == init["card"]["card_id"]
    assert instant(timing["withdraw"]) < instant(init["card"]["case_next_session_open"])
    return received


def verify(out):
    assert out.is_relative_to(HERE) and not out.exists()
    out.mkdir(parents=True)
    archive = CONTROL/"state"
    control = read(CONTROL/"verification.json")
    assert control["status"] == "PASS" and control["six_unique_receipts"]
    macys_document = read(WAVE6/"replay.json")
    citi_document = read(CITI/"replay.json")
    nvda_document = read(WAVE8/"RESULT.json")
    baseline_files = ["policies.sqlite3", "admitted_history.sqlite3", "opportunities.sqlite3"]
    input_paths = {CONTROL/"verification.json", *(archive/name for name in (*baseline_files, "feedback_receipts.sqlite3")),
                   WAVE6/"replay.py", WAVE6/"replay.json", WAVE8/"RESULT.json", RESEARCH/"real_handoff.py",
                   RESEARCH/"receive_research_annotation.py", TARGET_CLI, P1/"manifest.json", P1/"verify.py",
                   CITI/"replay_value.py", CITI/"replay.json", CITI/"quote_gap.json", CITI_PORTAL/"historical.json",
                   CITI_PORTAL/"withdrawn.json", CITI_PORTAL/"verification.json", DATA_SCOPE, DATA_TEMPLATE,
                   PORTAL/"serve.py", Path(feedback.__file__), Path(admitted.__file__), Path(replay.__file__), replay.CATALOG,
                   PORTAL/"domains/historical_performance/admitted_routes.py",
                   PORTAL/"domains/opportunities/routes.py", PORTAL/"domains/opportunities/store.py",
                   HERE.parent/"performance.py", HERE.parent/"history.py",
                   RESEARCH/"wave3/RESULT.json", RESEARCH/"wave4/RESULT.json",
                   CITI/"sources.json", CITI/"valuation_policy.json", WAVE6/"public_sources.json",
                   *[path for path in (WAVE6/"captured").glob("*.json")],
                   *[path for path in (CITI/"captured").iterdir() if path.is_file()]}
    for name in ("input", "05_initial", "05_preliminary", "01_value_initial", "01_value_withdraw", "02_value_initial",
                 "02_value_withdraw"):
        input_paths.add(SOURCE/(name+".json"))
    for row in read(replay.CATALOG)["packets"].values():
        input_paths.update(PROJECT/row[key]["path"] for key in ("packet","controller_history_receipt"))
    hashes = {str(path): digest(path) for path in sorted(input_paths)}
    cmds = Commands(out)
    cmds.script("pit_reference_selftests", DATA_TEMPLATE, is_json=False)
    assert cmds.script("frozen_Macys_quote_replay", WAVE6/"replay.py") == macys_document
    assert cmds.script("frozen_Citi_value_comparison", CITI/"replay_value.py") == citi_document
    screening = inventory(archive, citi_document, macys_document, nvda_document)
    write(out/"inventory.json", screening)
    selected_source = macys_document["result"]["preliminary"]
    prices = selected_source["prices"]
    for field in ("actual_opening_trade_timestamp_utc","historical_feed_available_at_utc",
                  "exact_bid_ask_and_sizes","executable_quote_usd","price_cap_usd"):
        assert prices[field] is None, field
    assert prices["daily_open_usd"] == "16.11" and prices["daily_bar_label_utc"] == "2024-11-25T14:30:00Z"
    assert macys_document["nyse_positive_control_records"] > 0
    timing = {"initial":read(SOURCE/"01_value_initial.json")["card"]["decision_at"],
              "withdraw":read(SOURCE/"01_value_withdraw.json")["card"]["decision_at"]}
    upstream_before = run_upstream(out, cmds, "before_feedback", timing)
    original_card = upstream_before["value_initial"]["card"]
    assert original_card["reported_close"]["close_usd"] == "16.30" and original_card["case_buy_price_cap"] == "18.10"

    raw = SOURCE/"input.json"
    packet_id = read(raw)["input_sha256"]
    cutoff_test = cmds.script("05_before_withdrawal_microsecond", RESEARCH/"real_handoff.py", "publish", raw,
                              "--expected-sha256", packet_id, "--as-of", before(timing["withdraw"]), "--usage", "historical_research")
    assert "Q3_2024_DISCLOSURE" not in cutoff_test["evidence"]
    live_replay = cmds.script("05_replay_checks_actual_historical_ingest", RESEARCH/"real_handoff.py", "publish", raw,
                               "--expected-sha256", packet_id, "--as-of", timing["initial"], "--usage", "replay")
    assert live_replay["evidence"] == {}
    init = upstream_before["value_initial"]
    assert cmds.script("02_annotation_before_initial_microsecond", RESEARCH/"receive_research_annotation.py",
                       init["card_path"], init["snapshot_path"], "--expected-card-id", original_card["card_id"],
                       "--as-of", before(timing["initial"]), expected=2,
                       reason="JUDGMENT_NOT_AVAILABLE")["status"] == "REJECTED"

    state = out/"local-state"
    state.mkdir()
    for name in baseline_files:
        assert not (archive/(name+"-wal")).exists() and not (archive/(name+"-journal")).exists()
        copyfile(archive/name, state/name)
        assert digest(archive/name) == digest(state/name)
    source_report = control["reports"]["new_Mom12m_policy"]
    run_id, release = source_report["source_run_id"], source_report["feedback_available_at"]
    inspect = ("inspect", "--source-run-id", run_id)
    denied = {}
    notes = {}
    cards_before = {}
    known = timestamp(replay.now().isoformat())
    with app(state, cmds.logs) as port:
        for key, cutoff in timing.items():
            res, detail = get(port, OPPORTUNITY, as_of=cutoff, known_as_of=known)
            assert res == 200 and detail["items"][0]["card"] == upstream_before[
                "value_initial" if key == "initial" else "value_withdraw"]["card"]
            assert not detail["items"][0]["can_create_execution_target"]
            cards_before[key] = detail
        assert get(port, OPPORTUNITY, as_of=timing["initial"], known_as_of=timing["initial"])[0] == 404
        assert cards_before["withdraw"]["items"][0]["display_status"] == "watch"
        _, at_open = get(port, OPPORTUNITY, as_of=original_card["case_next_session_open"], known_as_of=known)
        assert at_open["items"][0]["card"] == cards_before["withdraw"]["items"][0]["card"]
        assert at_open["items"][0]["display_status"] == "watch" and not at_open["items"][0]["can_create_execution_target"]
        fixed = {name: digest(state/name) for name in baseline_files}
        for key, cutoff in (("card_decision", timing["initial"]), ("card_withdrawal", timing["withdraw"]),
                            ("one_microsecond_before_report", before(release))):
            denied[key] = cmds.feed(state, key, *inspect, "--as-of", cutoff, expected=2, reason="FEEDBACK_NOT_YET_AVAILABLE")
        assert groups(state/"feedback_receipts.sqlite3") == {}
        binding = cmds.feed(state, "feedback_at_published_first_instant", *inspect, "--as-of", release)
        assert binding["report_id"] == source_report["report_id"] and binding["policy_scope"] == "value"
        outcome, prior_report = get(port, admitted.API+"/"+run_id, decision_at=before(release))
        assert outcome == 200 and prior_report["status"] == "not_yet_available"
        outcome, actual_report = get(port, admitted.API+"/"+run_id, decision_at=release)
        assert outcome == 200 and actual_report["report"]["report_id"] == binding["report_id"]
        assert actual_report["run"]["opportunity"] is None and actual_report["feedback"]["hypothesis_assessment"] == "not_evaluated"
        args = ("receive","--source-run-id",run_id,"--as-of",release,"--strategy-id",binding["strategy_id"],
                "--report-id",binding["report_id"],"--policy-id",binding["policy_id"],"--target-set-sha256",
                binding["target_set_sha256"])
        for consumer, card in (("01", original_card), ("02", upstream_before["value_withdraw"]["card"])):
            denied["attach_untested_card_"+consumer] = cmds.feed(state, "feedback_wrong_card_"+consumer, *args,
                "--consumer", consumer, "--card-id", card["card_id"], expected=2, reason="NO_ORIGINATING_01_JUDGMENT")
        assert groups(state/"feedback_receipts.sqlite3") == {}
        for consumer in ("01","02"):
            note = cmds.feed(state, "feedback_real_independent_reception_"+consumer, *args, "--consumer", consumer)
            assert note["status"] == "RESEARCH_EVIDENCE_ACCEPTED" and note["originating_judgment_card_id"] is None
            assert note["hypothesis_assessment"] == "not_evaluated" and note["decision_effect"] == "none"
            assert note["score_effect"] == note["target_effect"] == "none"
            assert note["research_attachment"] == ("unlinked_strategy_observation" if consumer == "01" else "frozen_02_target_set")
            assert note["replayed_as_of"] == release and instant(note["received_at"]) > instant(release)
            notes[consumer] = note
            write(out/f"report_feedback_{consumer}.json", note)
        assert groups(state/"feedback_receipts.sqlite3") == {"feedback_receipt":2}
        receipt_clock = timestamp(replay.now().isoformat())
        status, page = get(port, "/apps/web/admitted-research-history",as_html=True, run_id=run_id,decision_at=receipt_clock)
        assert status == 200 and 'id="feedback-receipts"' in page and "独立策略观察" in page and "原目标版本" in page
        assert original_card["card_id"] not in page
        (out/"report_after_feedback.html").write_text(page)
        for key, cutoff in timing.items():
            assert get(port, OPPORTUNITY, as_of=cutoff, known_as_of=known) == (200,cards_before[key])
        assert get(port, OPPORTUNITY, as_of=original_card["case_next_session_open"], known_as_of=known) == (200,at_open)
        assert all(digest(state/name) == value for name,value in fixed.items())
        upstream_after = run_upstream(out,cmds,"after_feedback",timing)
        for label in upstream_before:
            for stage in ("card","annotation","snapshot"):
                assert upstream_after[label][stage] == upstream_before[label][stage]

    with app(state, cmds.logs) as port:
        for key, cutoff in timing.items():
            assert get(port, OPPORTUNITY, as_of=cutoff, known_as_of=known) == (200,cards_before[key])
        assert get(port, admitted.API+"/"+run_id, decision_at=release) == (200, actual_report)
        for consumer,note in notes.items():
            assert cmds.feed(state, "read_reopened_"+consumer, "read", "--receipt-id", note["receipt_id"]) == note
    assert all(digest(Path(path)) == value for path,value in hashes.items())
    result = {"status":"ISSUES","verification_status":"PASS_NEGATIVE_PATH",
              "verified_at_melbourne":replay.now().astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
              "inventory":screening,"selected_original_01_card":original_card,
              "withdrawal":upstream_before["value_withdraw"]["annotation"]["research_change"],
              "status_at_scheduled_open":at_open["items"][0]["display_status"],
              "raw_price_evidence":prices,"native_02_annotations":{label:row["annotation"] for label,row in upstream_before.items()},
              "feedback_boundary_denials":denied,"published_unlinked_report":actual_report,"independent_receipts":notes,
              "unchanged_after_feedback_and_reopen":True,"actual_historical_project_ingestion":live_replay["evidence"],
              "source_sha256_before_and_after":hashes,"command_count":len(cmds.logs),"commands":cmds.logs,
              "child_exit_counts":dict(Counter(row["exit_code"] for row in cmds.logs)),
              "missing_minimum_evidence":[
                  "Valid 01 judgment/version with authorized execution policy and as-of ingest. The existing Macy value card is withdrawn before opening and cannot be retroactively revived.",
                  "For the chosen window, use authorized raw venue auction evidence with event and UTC receive times, ID, price, size and participation eligibility; or eligible two-sided quote with source, bid/ask, sizes, event and receive clocks, state/correction and permitted use.",
                  "A versioned 02 target that references the same 01 judgment, stable instrument and actual as-of score/batch and policy; the documented reports have no such origin."]}
    write(out/"verification.json", result)
    print(json.dumps({"status":result["status"],"verification_status": result["verification_status"],
                      "counts":result["child_exit_counts"],"case":"Macy's value","decision":"withdrawn before open",
                      "negative_binding_checks":len(denied),"receipt_count":len(notes),
                      "verification":str(out/"verification.json")},ensure_ascii=False))


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
