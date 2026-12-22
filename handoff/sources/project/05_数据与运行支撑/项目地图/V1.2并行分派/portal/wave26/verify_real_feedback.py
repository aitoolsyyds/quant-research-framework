"""Audit exact historical decision keys and replay native 04 to 01/02 feedback."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
import time
from urllib.request import ProxyHandler, build_opener
from urllib.parse import urlencode


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
V12 = WAVE.parents[1]
ARCHIVE = V12 / "research/wave17/moderator_canonical/state"
MATRIX = V12 / "research/wave23/moderator_20261208_1424/matrix.json"
BRPA = MATRIX.with_name("brpa_envelope.json")
SELECT = V12 / "selection/selection.py"
CATALOG = PORTAL / "domains/user_config/research_packets.json"
API = "/api/admitted-research-history"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def json_file(path):
    return json.loads(path.read_bytes())


def utc(value):
    return datetime.fromisoformat(value)


def at(time):
    return time.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def before(value):
    return at(utc(value) - timedelta(microseconds=1))


def native_rows(path, query, params=()):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(query, params).fetchall()


def records(path, kind):
    rows = native_rows(path, "SELECT body, digest FROM portal_records WHERE kind=? ORDER BY id", (kind,))
    assert all(sha256(body.encode()).hexdigest() == seal for body, seal in rows)
    return [json.loads(body) for body, _ in rows]


def verify(out):
    out.mkdir()
    baseline, state = out / "original_state_copy", out / "republication_state"
    baseline.mkdir()
    state.mkdir()
    files = ("policies.sqlite3", "opportunities.sqlite3", "admitted_history.sqlite3", "feedback_receipts.sqlite3")
    inputs = {ARCHIVE / name: digest(ARCHIVE / name) for name in files}
    for name in files:
        src = ARCHIVE / name
        assert not any(Path(str(src) + suffix).exists() for suffix in ("-wal", "-journal"))
        copyfile(src, baseline / name)
        if name in files[:2]:
            copyfile(src, state / name)
    for path in (MATRIX, BRPA, CATALOG, SELECT, PORTAL / "serve.py",
                 PORTAL / "domains/historical_performance/feedback.py",
                 PORTAL / "domains/historical_performance/admitted.py",
                 PORTAL / "domains/historical_performance/research_registration.py"):
        inputs[path] = digest(path)
    commands, requests, processes = [], [], []

    def cli(name, argv, expected=0):
        command = [sys.executable, "-B", *map(str, argv)]
        completed = subprocess.run(command, cwd=PORTAL, capture_output=True, timeout=40)
        path = out / (name + ".json")
        path.write_bytes(completed.stdout)
        commands.append({"name": name, "argv": command, "cwd": str(PORTAL), "exit": completed.returncode,
                         "body_sha256": digest(path)})
        assert completed.returncode == expected, (command, completed.stdout, completed.stderr)
        return json.loads(completed.stdout)

    def invoke(name, module, directory, op, *args, expected=0):
        return cli(name, ("-m", "domains.historical_performance." + module, "--state-dir", directory, op, *args), expected)

    @contextmanager
    def serve(name):
        args = [sys.executable, "-B", "serve.py", "--port", "0", "--state-dir", str(state)]
        log = out / (name + ".log")
        with log.open("wb") as stream:
            proc = subprocess.Popen(args, cwd=PORTAL, stdout=stream, stderr=stream, stdin=subprocess.DEVNULL)
            proof = {"name": name, "pid": proc.pid, "cwd": str(PORTAL), "argv": args}
            processes.append(proof)
            try:
                limit = time.monotonic() + 12
                while time.monotonic() < limit:
                    lines = log.read_text().splitlines()
                    listener = next((line for line in lines if line.startswith("Investment OS: http://127.0.0.1:")), None)
                    if listener:
                        proof["listen"] = listener.split(" ", 2)[2].removesuffix("/apps/web/")
                        break
                    assert proc.poll() is None, lines
                    time.sleep(0.02)
                else:
                    raise RuntimeError("Portal failed to start")
                yield proof["listen"]
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proof["exit"] = proc.wait(timeout=8)
                proof["log_sha256"] = digest(log)

    opener = build_opener(ProxyHandler({}))

    def web(name, base, path, *, html=False, **query):
        url = base + path + ("?" + urlencode(query) if query else "")
        with opener.open(url, timeout=15) as response:
            status, raw = response.status, response.read()
        save = out / (name + (".html" if html else ".json"))
        save.write_bytes(raw)
        requests.append({"name": name, "url": url, "status": status, "body_sha256": digest(save)})
        assert status == 200
        return raw.decode() if html else json.loads(raw)

    historical = records(baseline / files[2], "run")
    publication = {row["run_id"]: row for row in records(baseline / files[2], "publication")}
    original_annotations = records(baseline / files[3], "01_research_annotation")
    original_receipts = records(baseline / files[3], "feedback_receipt")
    assert len(historical) == 3 and len(original_receipts) == 6 and len(original_annotations) == 2
    sample_runs = {}
    for row in sorted(historical, key=lambda value: value["registered_at"]):
        sample_runs.setdefault(row["strategy_id"].rsplit(":", 1)[-1], row)
    assert set(sample_runs) == {"Mom12m", "AssetGrowth"}

    packets = json_file(CATALOG)["packets"]
    evidence_matrix = json_file(MATRIX)["cases"]
    targets = {}
    for packet in packets.values():
        ref = packet["packet"]
        path = PROJECT / ref["path"]
        assert digest(path) == ref["sha256"]
        inputs[path] = ref["sha256"]
        for step in json_file(path)["periods"]:
            envelope = step["target"]
            item = envelope["target"]
            assert item["execution_binding"]["judgment_version"] is None
            targets[envelope["target_id"]] = (item, step["open_at"], packet)
    assert len(targets) == 6
    cards = []
    for case in evidence_matrix:
        src = PROJECT / case["local_research_source"]
        inputs[src] = digest(src)
        key, security = case["decision_at"], case["original_score_security_id"]
        candidates = [(target_id, target, open_at, packet, row)
                      for target_id, (target, open_at, packet) in targets.items()
                      if security is not None and utc(target["decision_at"]) == utc(key)
                      for row in target["positions"] if row["security_id"] == security]
        assert [item[0] for item in candidates] == [item["target_id"] for item in case["frozen_02_matches"]]
        result = {"symbol": case["symbol"], "case_id": case["case_id"], "card_id": case["card_id"],
                  "security_id": security, "decision_at": key, "strict_inputs": case["strict_inputs"], "matches": []}
        for target_id, target, open_at, packet, position in candidates:
            run = sample_runs[packet["experiment_id"].rsplit(":", 1)[-1]]
            events = [json.loads(row[0]) for row in native_rows(baseline / files[0],
                      "SELECT snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq", (run["source_run_id"],))]
            event, = [row for row in events if row["kind"] == "rebalance" and row["target_id"] == target_id]
            assert utc(key) < utc(open_at) == utc(event["as_of"])
            report = publication[run["run_id"]]
            assert event["event_upper_seq"] <= run["event_upper_seq"]
            assert utc(event["as_of"]) < utc(run["registered_at"]) <= utc(report["feedback_available_at"])
            result["matches"].append({"target_id": target_id, "factor_id": target["factor_id"],
                                      "definition_version": target["definition_version"], "batch_id": target["batch_id"],
                                      "rank": position["rank"], "score": position["score"],
                                      "target_weight": position["target_weight"],
                                      "execution_binding": target["execution_binding"], "native_open_at": event["as_of"],
                                      "native_event_upper_seq": event["event_upper_seq"],
                                      "native_event_ledger_id": event["ledger_id"],
                                      "native_run_id": run["source_run_id"], "report_id": report["report_id"],
                                      "original_report_first_available_at": report["feedback_available_at"],
                                      "native_security_fills": [row for row in event["fills"] if row["security_id"] == security],
                                      "native_security_position": event["positions"].get(security)})
        cards.append(result)
    exact = {row["symbol"]: row for row in cards if row["matches"]}
    assert set(exact) == {"MARA", "AMTX", "BRPA"}
    assert all(all(value is None for value in row["strict_inputs"].values()) for row in exact.values())
    assert exact["MARA"]["matches"][0]["factor_id"] == exact["AMTX"]["matches"][0]["factor_id"] == "Mom12m"
    assert exact["BRPA"]["matches"][0]["factor_id"] == "AssetGrowth"
    annotations = {row["symbol"]: row for row in original_annotations}
    assert set(annotations) == {"MARA", "AMTX"}
    for symbol, row in exact.items():
        source_case = next(case for case in evidence_matrix if case["symbol"] == symbol)
        path = BRPA if symbol == "BRPA" else PROJECT / source_case["local_research_source"]
        card = json_file(path)["card"]
        assert row["card_id"] == card["card_id"] and card["execution_eligible"] is False
        original_target = row["matches"][0]["target_id"]
        if symbol in annotations:
            archived = annotations[symbol]
            assert archived["original_02_target_id"] == original_target and archived["card_id"] == card["card_id"]
            assert archived["historical_project_ingestion_at"] is archived["analysis_target"] is None
            original = invoke(symbol + "_annotation_repeated", "feedback", baseline, "receive-research",
                              "--case-id", row["case_id"], "--card-id", row["card_id"], "--target-id", original_target)
            assert original == archived
            earlier = invoke(symbol + "_annotation_early", "feedback", baseline, "read-research",
                             "--receipt-id", archived["receipt_id"], "--as-of", before(archived["received_at"]), expected=2)
            assert earlier["reason"] == "RESEARCH_RECEIPT_NOT_VISIBLE"
            first = invoke(symbol + "_annotation_first", "feedback", baseline, "read-research",
                           "--receipt-id", archived["receipt_id"], "--as-of", archived["received_at"])
            assert first == archived
            row["persisted_01_research_annotation"] = archived
        else:
            rejection = invoke("BRPA_annotation_unregistered", "feedback", baseline, "receive-research",
                               "--case-id", row["case_id"], "--card-id", row["card_id"],
                               "--target-id", original_target, expected=2)
            assert rejection["reason"] == "RESEARCH_CASE_UNKNOWN"
            row["persisted_01_research_annotation"] = None
        denial = cli(symbol + "_real_02_target_refusal", (SELECT, "--judgment-card", path,
                                                         "--admission-id", "unregistered-review"), 2)
        assert denial["reason"] == "ANNOTATION_OR_UNQUALIFIED_CARD"
        row["actual_02_target_denial"] = denial["reason"]

    result_by_strategy = {}
    dbs = (state / files[0], state / files[1])
    untouched = {path: digest(path) for path in dbs}
    for label, run in sample_runs.items():
        name = label.lower()
        run_id = run["source_run_id"]
        old = publication[run["run_id"]]
        read = ("--source-run-id", run_id)
        same = [row for row in exact.values() if row["matches"][0]["factor_id"] == label]
        old_read = invoke(name + "_stored_04", "admitted", baseline, "read", *read,
                          "--decision-at", old["feedback_available_at"])
        assert old_read["report"]["report_id"] == old["report_id"]
        old_early = invoke(name + "_stored_04_before_first", "feedback", baseline, "inspect",
                           *read, "--as-of", before(old["feedback_available_at"]), expected=2)
        assert old_early["reason"] == "FEEDBACK_NOT_YET_AVAILABLE"
        for row in same:
            answer = invoke(row["symbol"] + "_original_decision_invisible", "feedback", baseline,
                            "inspect", *read, "--as-of", row["decision_at"], expected=2)
            assert answer["reason"] == "FEEDBACK_NOT_YET_AVAILABLE"
        args = (*read, "--event-upper-seq", run["event_upper_seq"], "--experiment-id", run["strategy_id"],
                "--policy-scope", run["policy_scope"])
        published = invoke(name + "_fresh_04", "admitted", state, "publish", *args)
        assert published["history"]["performance"] == old_read["report"]
        release = published["feedback"]["available_at"]
        assert utc(release) > utc(old["feedback_available_at"])
        assert published["feedback"]["feedback_id"] != old_read["feedback"]["feedback_id"]
        inspect = invoke(name + "_first_cutoff", "feedback", state, "inspect", *read, "--as-of", release)
        assert inspect["feedback_available_at"] == release and len(inspect["original_target_versions"]) == 3
        pairs = ("strategy_id", "report_id", "policy_id", "target_set_sha256")
        bound = [arg for key in pairs for arg in ("--" + key.replace("_", "-"), inspect[key])]
        ids = []
        receipts = []
        for consumer in ("01", "02"):
            head = (*read, "--consumer", consumer, *bound)
            denied = invoke(f"{name}_{consumer}_early", "feedback", state, "receive", *head,
                            "--as-of", before(release), expected=2)
            assert denied["reason"] == "FEEDBACK_NOT_YET_AVAILABLE"
            for row in same:
                denied = invoke(f"{row['symbol']}_{consumer}_cannot_bind_card", "feedback", state, "receive",
                                *head, "--as-of", release, "--card-id", row["card_id"], expected=2)
                assert denied["reason"] == "NO_ORIGINATING_01_JUDGMENT"
            accepted = invoke(f"{name}_{consumer}_accept_at_first", "feedback", state, "receive",
                              *head, "--as-of", release)
            assert accepted["replayed_as_of"] == accepted["feedback_available_at"] == release
            assert utc(accepted["received_at"]) > utc(release)
            assert accepted["originating_judgment_card_id"] is None
            attach = "unlinked_strategy_observation" if consumer == "01" else "frozen_02_target_set"
            assert accepted["research_attachment"] == attach
            assert {accepted[key] for key in ("decision_effect", "score_effect", "target_effect", "training_use")} == {"none"}
            for row in same:
                assert row["matches"][0]["target_id"] in {item["target_id"] for item in accepted["original_target_versions"]}
            ids.append(accepted["receipt_id"])
            receipts.append((accepted, head))
        result_by_strategy[label] = {"run_id": run_id, "report_id": old["report_id"],
                                    "strategy_id": run["strategy_id"], "policy_id": run["policy_id"],
                                    "source_ledger_id": inspect["source_ledger_id"],
                                    "original_04_available_at": old["feedback_available_at"],
                                    "replayed_04_available_at": release, "target_set_sha256": inspect["target_set_sha256"],
                                    "members": [row["symbol"] for row in same], "receipt_ids": ids,
                                    "closing_nav": old_read["report"]["closing_nav"], "receipts": receipts,
                                    "publish_args": args}

    baseline_02 = result_by_strategy["Mom12m"]
    other = result_by_strategy["AssetGrowth"]
    ref = ("--source-run-id", baseline_02["run_id"], "--consumer", "02",
           "--as-of", baseline_02["replayed_04_available_at"],
           "--strategy-id", baseline_02["strategy_id"], "--policy-id", baseline_02["policy_id"])
    crossed_target = invoke("different_actual_target_set_denied", "feedback", state, "receive", *ref,
                            "--report-id", baseline_02["report_id"], "--target-set-sha256",
                            other["target_set_sha256"], expected=2)
    assert crossed_target["reason"] == "FEEDBACK_02_TARGET_VERSION_MISMATCH"
    crossed_report = invoke("different_actual_report_denied", "feedback", state, "receive", *ref,
                            "--report-id", other["report_id"], "--target-set-sha256",
                            baseline_02["target_set_sha256"], expected=2)
    assert crossed_report["reason"] == "FEEDBACK_REPORT_VERSION_MISMATCH"

    before_boot = {p: digest(state / p) for p in (files[2], files[3])}
    visible = {}
    for boot in ("first_boot", "reopened"):
        with serve(boot) as base:
            original_cards = web(boot + "_historical_cards", base, "/api/opportunities", scope="historical",
                                 as_of="2025-02-01T00:00:00Z")
            if boot == "first_boot":
                saved_cards = original_cards["items"]
            else:
                assert original_cards["items"] == saved_cards
            for label, entry in result_by_strategy.items():
                key = label.lower()
                route = f"{API}/{entry['run_id']}"
                release = entry["replayed_04_available_at"]
                if boot == "first_boot":
                    old_cut = web(key + "_before_04", base, route, decision_at=before(release))
                    assert old_cut["status"] == "not_yet_available" and "receipts" not in old_cut
                    at_release = web(key + "_at_04", base, route, decision_at=release)
                    assert at_release["feedback"]["available_at"] == release and "receipts" not in at_release
                    boundary = entry["receipts"][0][0]["received_at"]
                    just_before = web(key + "_before_01_receive", base, route, decision_at=before(boundary))
                    assert "receipts" not in just_before
                    at_01 = web(key + "_at_01_receive", base, route, decision_at=boundary)
                    assert [row["consumer"] for row in at_01["receipts"]] == ["01"]
                    second = entry["receipts"][1][0]["received_at"]
                    just_before_02 = web(key + "_before_02_receive", base, route, decision_at=before(second))
                    assert [row["consumer"] for row in just_before_02["receipts"]] == ["01"]
                final_cut = entry["receipts"][1][0]["received_at"]
                data = web(boot + "_" + key + "_both_received", base, route, decision_at=final_cut)
                assert [row["receipt_id"] for row in data["receipts"]] == entry["receipt_ids"]
                assert data["report"]["report_id"] == entry["report_id"]
                view = web(boot + "_" + key + "_page", base, "/apps/web/admitted-research-history",
                           html=True, run_id=entry["run_id"], decision_at=final_cut)
                assert all(text in view for text in ("反馈接收", "独立策略观察", "原目标版本", entry["report_id"]))
                if boot == "first_boot":
                    visible[label] = (data, view)
                else:
                    assert visible[label] == (data, view)
    for label, entry in result_by_strategy.items():
        same_pub = invoke(label + "_04_retry", "admitted", state, "publish", *entry["publish_args"])
        assert same_pub["feedback"]["available_at"] == entry["replayed_04_available_at"]
        for previous, head in entry["receipts"]:
            name = f"{label}_{previous['consumer']}"
            restored = invoke(name + "_read_after_reopen", "feedback", state, "read",
                              "--receipt-id", previous["receipt_id"])
            assert restored == previous
            retry = invoke(name + "_repeat", "feedback", state, "receive", *head,
                           "--as-of", entry["replayed_04_available_at"])
            assert retry == previous
        entry["receipts"] = [item[0] for item in entry["receipts"]]
    assert all(digest(state / name) == checksum for name, checksum in before_boot.items())
    assert all(digest(path) == checksum for path, checksum in untouched.items())
    assert len(records(state / files[3], "feedback_receipt")) == 4
    assert len(records(state / files[3], "01_research_annotation")) == 0
    assert all(digest(baseline / name) == inputs[ARCHIVE / name] for name in files)
    assert all(digest(path) == checksum for path, checksum in inputs.items())
    assert len({row["pid"] for row in processes}) == 2 and all(row["exit"] == -15 for row in processes)
    return {"status": "PASS_REAL_02_AND_CAUSAL_01_REFUSAL", "strict_originating_01_count": 0,
            "target_versions_checked": len(targets), "exact_key_matches": exact,
            "cases": cards, "native_reports": result_by_strategy, "commands": commands,
            "http_requests": requests, "processes": processes,
            "sha256_before_after": {str(path): checksum for path, checksum in inputs.items()},
            "reopened_displays_identical": True, "source_03_and_01_unchanged": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    destination = parser.parse_args().out.resolve()
    assert destination.is_relative_to(WAVE)
    evidence = verify(destination)
    (destination / "verification.json").write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: evidence[key] for key in ("status", "strict_originating_01_count", "target_versions_checked")}))
