"""Apply the 03-only patch in an isolated mirror and compare the real original paths."""
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
AREA = Path("05_数据与运行支撑")
MAP = AREA / "项目地图"
LANES = MAP / "V1.2并行分派"
W16 = LANES / "execution/wave16"
W17 = LANES / "execution/wave17"
RESEARCH = LANES / "research/wave4"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
PORTAL = AREA / "Investment_OS_2.0"
USER_POLICY = PORTAL / "domains/user_config"
POLICY_DEPS = LANES / "portal"
STOCK = PROJECT / LANES / "execution/wave11/moderator_recheck/input"
ETF = PROJECT / LANES / "assets/wave2/moderator_canonical_dividend"
FIXTURE = W16 / "moderator_recheck/fixtures"
ENGINE = "historical_spx_research.py"
ETF_CASES = ("sell_before_ex", "sell_on_ex", "sell_after_ex", "buy_on_ex_only", "hold_through_pay")


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text())


def save(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def operate_control(mirror, db, mode):
    sys.path.insert(0, str(mirror / NATIVE))
    import historical_portfolio as native
    if mode == "policy_namespace":
        sys.path.insert(0, str(mirror / PORTAL))
        from domains.user_config.replay import approved_packet
        from domains.user_config.store import SimulationPolicies
        SimulationPolicies(db).initialize()
        catalog = read(mirror / USER_POLICY / "research_packets.json")
        keys = []
        for key, value in catalog["packets"].items():
            # No operational account policy is created. Read a known allowed
            # stock entry to prove this is the complete pinned catalog.
            approved_packet(mirror / value["packet"]["path"], key, value["policy_scopes"][0])
            keys.append(key)
        print(json.dumps({"formal_catalog_controls": keys, "activated_real_policy": False}))
        return
    packet = read(STOCK / "03_packet.json")
    if mode == "original_stock_rejects_osi":
        selection = packet["periods"][0]["target"]
        selection["target"]["positions"][0]["security_id"] = "OSI:SPX   230915C04490000"
        selection["target_id"] = native.hash_body(selection["target"])
        native.persist(db, packet)
        raise RuntimeError("original stock entry must reject option identifier")
    WMT = native.load_book(STOCK / "03.sqlite3", native.hash_body(packet))
    observed = native.persist(db, packet)
    assert observed == WMT
    if mode == "stock":
        print(json.dumps(observed, ensure_ascii=False))
        return
    result = {}
    for name in ETF_CASES:
        packet = read(ETF / (name + ".json"))
        original = native.load_book(ETF / "etf.sqlite3", native.hash_body(packet))
        displayed = native.persist(db, packet)
        assert original == displayed
        events = [posting for row in displayed["events"] for posting in row.get("dividend_postings", [])]
        # Captured in native SQLite; independently grade the actual event
        # balances from the archived controller book even if names differ.
        ex, = [row for row in displayed["events"] if row["kind"] == "settle"
               and row["as_of"].startswith("2021-06-18")]
        pay, = [row for row in displayed["events"] if row["kind"] == "settle"
                and row["as_of"].startswith("2021-07-30")]
        result[name] = {"book_sha256": native.hash_body(displayed), "run_id": displayed["run_id"],
                        "ex_receivable": ex["cash_receivables_total"], "ex_cash": ex["cash"],
                        "value_day_receivable": pay["cash_receivables_total"], "value_day_cash": pay["cash"],
                        "value_day_cash_credit": pay["dividend_postings"][0]["cash_credit"],
                        "last_nav": displayed["events"][-1]["nav_exact"], "dividend_postings": len(events)}
    print(json.dumps({"stock_book_sha256": native.hash_body(observed), "etf": result}, ensure_ascii=False))


def replay_with_changed_target(mirror, intact_db, edited_db):
    sys.path.insert(0, str(mirror / NATIVE))
    import earlier_spx_candidate as prior
    with closing(sqlite3.connect(intact_db.as_uri() + "?mode=ro", uri=True)) as source, \
         closing(sqlite3.connect(edited_db)) as db, db:
        source.backup(db)
        terms = prior.accepted_terms()
        config, old_events, old_requests = prior.book_from(db, terms)
        old_id = config["target"]["target_id"]
        target = config["target"]["target"]
        target.update(decision_at="2023-08-25T19:44:58Z", expires_at="2023-08-25T19:46:01Z")
        new_id = prior.hash_body(target)
        assert new_id != old_id
        config["target"]["target_id"] = new_id
        db.execute("UPDATE option_runs SET body=?,digest=?", (prior.encoded(config), prior.hash_body(config)))
        previous = None
        for old_event, old_request in zip(old_events, old_requests, strict=True):
            request = {**old_request, "target_id": new_id}
            if request["kind"] == "cash_delivery":
                request["reference_sha256"] = previous["ledger_id"]
            rebuilt = prior.event_for(config, terms, previous, request, old_event["recorded_at_utc"])
            db.execute("UPDATE option_events SET request=?,body=?,ledger_id=? WHERE run_id=? AND seq=?",
                       (prior.encoded(request), prior.encoded(rebuilt), rebuilt["ledger_id"], config["run_id"],
                        rebuilt["event_upper_seq"]))
            previous = rebuilt
    accepted_before = prior.load_book(edited_db)
    assert accepted_before["config"]["target"]["target_id"] == new_id
    assert len(accepted_before["events"]) == 5
    print(json.dumps({"old_target_id": old_id, "changed_target_id": new_id, "previous_read_exit": 0,
                      "recomputed_events": len(accepted_before["events"])}))


def main(name):
    out = (HERE / name).resolve()
    assert out.parent == HERE
    out.mkdir()
    mirror = out / "mirror"
    native_dir = mirror / NATIVE
    native_dir.mkdir(parents=True)
    for name in ("historical_portfolio.py", "historical_risk.py", "paper_ledger.py"):
        shutil.copyfile(PROJECT / NATIVE / name, native_dir / name)
    config_dir = mirror / USER_POLICY
    config_dir.mkdir(parents=True)
    for member in ("store.py", "replay.py", "research_packets.json"):
        shutil.copyfile(PROJECT / USER_POLICY / member, config_dir / member)
    (mirror / POLICY_DEPS).mkdir(parents=True)
    for name in ("history.py", "performance.py"):
        shutil.copyfile(PROJECT / POLICY_DEPS / name, mirror / POLICY_DEPS / name)
    # Only the canonically approved stock packet/receipt dependencies needed
    # for the positive gate contrast. No policy data from an operational account.
    catalog = read(config_dir / "research_packets.json")
    for record in catalog["packets"].values():
        for key in ("packet", "controller_history_receipt"):
            relative = Path(record[key]["path"])
            (mirror / relative).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(PROJECT / relative, mirror / relative)
    (mirror / RESEARCH).mkdir(parents=True, exist_ok=True)
    for filename in ("build_inputs.py", "option_replay.py"):
        shutil.copyfile(PROJECT / RESEARCH / filename, mirror / RESEARCH / filename)
    (mirror / RESEARCH / "moderator_recheck").mkdir()
    for filename in ("evidence.json", "verification.json"):
        shutil.copyfile(PROJECT / RESEARCH / "moderator_recheck" / filename,
                        mirror / RESEARCH / "moderator_recheck" / filename)
    (mirror / FIXTURE).mkdir(parents=True)
    for item in (PROJECT / FIXTURE).glob("*.json"):
        shutil.copyfile(item, mirror / FIXTURE / item.name)
    shutil.copyfile(PROJECT / W16 / "policy.json", mirror / W16 / "policy.json")
    work = mirror / W17
    work.mkdir()
    app = native_dir / ENGINE
    db = work / "03_candidate.sqlite3"
    policy_db = work / "policies.sqlite3"
    commands, checks = [], []
    before = {str(path): sha(PROJECT / path) for path in (
        NATIVE / "historical_portfolio.py", NATIVE / "historical_risk.py", NATIVE / "paper_ledger.py",
        USER_POLICY / "store.py", USER_POLICY / "replay.py", USER_POLICY / "research_packets.json",
        POLICY_DEPS / "history.py", POLICY_DEPS / "performance.py",
        W16 / "policy.json", W16 / "moderator_recheck/verification.json", RESEARCH / "moderator_recheck/evidence.json",
        ETF.relative_to(PROJECT) / "etf.sqlite3", ETF.relative_to(PROJECT) / "receipt.json",
        STOCK.relative_to(PROJECT) / "03.sqlite3", STOCK.relative_to(PROJECT) / "03_packet.json",
    )}

    def check(label, condition):
        assert condition, label
        checks.append(label)

    def call(label, argv, *, status=0, reason=None, parse=True, cwd=mirror):
        cmd = [str(arg) for arg in argv]
        result = subprocess.run(cmd, cwd=cwd, text=True, capture_output=True, timeout=20)
        (out / (label + ".log")).write_text(result.stdout + result.stderr)
        commands.append({"label": label, "command": shlex.join(cmd), "cwd": str(cwd), "exit": result.returncode})
        check(label + " actual exit", result.returncode == status)
        if reason:
            check(label + " rejection reason", reason in (result.stderr + result.stdout))
        if status == 0 and parse:
            return json.loads(result.stdout)
        return result.stdout

    def native_cli(label, *args, target=db, **kwargs):
        return call(label, [sys.executable, "-B", app, "--db", target, *args], **kwargs)

    script = Path(__file__).resolve()
    patch = ["patch", "-p1", "-f", "-i", HERE / "03_spx_research_entry.patch"]
    call("patch_dry_run", [*patch, "--dry-run"], parse=False)
    call("patch_apply_in_isolated_mirror", patch, parse=False)
    check("patch adds only one 03 entry file and exactly matches review bytes",
          sha(app) == sha(HERE / ENGINE)
          and {entry.name for entry in native_dir.glob("*.py")} ==
              {"historical_portfolio.py", "historical_risk.py", "paper_ledger.py", ENGINE})
    stock_0 = call("actual_03_stock_before_option", [sys.executable, "-B", script, "--control", mirror, db, "stock"])
    control_0 = call("actual_03_all_etf_cases_before_option", [sys.executable, "-B", script, "--control", mirror, db, "etf"])
    check("real original ETF boundary is still exercised",
          Decimal(control_0["etf"]["sell_on_ex"]["ex_receivable"]) > 0
          and Decimal(control_0["etf"]["sell_on_ex"]["ex_cash"]) == Decimal("1331.64")
          and Decimal(control_0["etf"]["sell_on_ex"]["value_day_receivable"]) == 0
          and Decimal(control_0["etf"]["sell_on_ex"]["value_day_cash_credit"]) == Decimal("321.63")
          and Decimal(control_0["etf"]["buy_on_ex_only"]["ex_receivable"]) == 0
          and Decimal(control_0["etf"]["buy_on_ex_only"]["value_day_cash_credit"]) == 0
          and control_0["etf"]["sell_on_ex"]["dividend_postings"] == 2
          and Decimal(control_0["etf"]["sell_on_ex"]["last_nav"]) == Decimal("99054.94"))
    initial = sha(db)
    call("actual_03_stock_path_rejects_osi", [sys.executable, "-B", script, "--control", mirror, db,
                                            "original_stock_rejects_osi"], status=1, reason="HISTORICAL_TARGET_WEIGHT_INVALID")
    check("original route rejection did not write to stock or ETF", initial == sha(db))
    gate = call("formal_pinned_catalog_positive_controls", [sys.executable, "-B", script, "--control", mirror, policy_db,
                                                           "policy_namespace"])
    check("two stock packs admitted by official catalog check and no actual effective account created",
          len(gate["formal_catalog_controls"]) == 2 and not gate["activated_real_policy"])
    policy_initial = sha(policy_db)
    candidate_target = mirror / FIXTURE / "target.json"
    actual_refusal = call("formal_cli_refuses_exact_spx_fixture", [sys.executable, "-B", "-m", "domains.user_config.replay",
                           "--policy-db", policy_db, "start", "--policy-scope", "value", "--packet", candidate_target,
                           "--packet-sha256", sha(candidate_target)], status=2, reason="HISTORICAL_PACKET_NOT_APPROVED",
                          cwd=mirror / PORTAL)
    check("unchanged official 03 policy rejection has no changes in its isolated policy store",
          json.loads(actual_refusal)["reason"] == "HISTORICAL_PACKET_NOT_APPROVED" and policy_initial == sha(policy_db))
    native_cli("research_entry_refuses_policy_db", "run", target=policy_db, status=1,
               reason="FORMAL_POLICY_DB_UNAVAILABLE_TO_RESEARCH_FIXTURE")
    invalid = mirror / "out_of_scope.sqlite3"
    native_cli("research_entry_refuses_outside_output", "run", target=invalid, status=1,
               reason="RESEARCH_OUTPUT_MUST_BE_IN_ISOLATION")
    check("out-of-scope write rejected before SQLite creation", not invalid.exists())
    open_path = mirror / FIXTURE / "open.json"
    original_fixture = open_path.read_bytes()
    updated = read(open_path)
    updated["option_points"] = "22.4100"
    save(open_path, updated)
    native_cli("sealed_stage_tamper_rejected_before_writes", "run", status=1,
               reason="RESEARCH_FIXTURE_HASH_MISMATCH:open")
    check("fixed-input tamper left stock and ETF SQLite bytes identical", sha(db) == initial)
    open_path.write_bytes(original_fixture)

    expiry = native_cli("start_only_through_expiry", "run", "--through", "expiry")
    phase = expiry["book"]["events"][-1]
    check("native isolated entry holds 172 USD separate from cash at expiry",
          phase["kind"] == "expiry" and phase["available_cash_cents"] == 776000
          and phase["settlement_receivable_cents"] == 17200 and len(expiry["book"]["events"]) == 4
          and expiry["book"]["formal_admission"] is expiry["formal_admission"] is False)
    check("candidate read-only snapshot reopens exact expiry state", native_cli("reopen_expiry", "read") == expiry["book"])
    cmd = [sys.executable, "-B", str(app), "--db", str(db), "run"]
    jobs = [subprocess.Popen(cmd, cwd=mirror, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) for _ in range(2)]
    replies = []
    try:
        for i, job in enumerate(jobs, 1):
            raw, err = job.communicate(timeout=15)
            label = "parallel_research_resume_" + str(i)
            (out / (label + ".log")).write_text(raw + err)
            commands.append({"label": label, "command": shlex.join(cmd), "cwd": str(mirror),
                             "pid": job.pid, "exit": job.returncode})
            check(label + " actual exit", job.returncode == 0)
            replies.append(json.loads(raw))
    finally:
        for job in jobs:
            if job.poll() is None:
                job.kill()
                job.wait(timeout=5)
    book = replies[0]["book"]
    last = book["events"][-1]
    check("two native resumes insert modeled cash only once and return the same book",
          sorted(row["actions"][-1]["status"] for row in replies) == ["INSERTED", "REPLAYED"]
          and replies[1]["book"] == book and len(book["events"]) == 5
          and last["available_cash_cents"] == last["nav_cents"] == 793200
          and last["available_cash_delta_cents"] == 17200 and last["settlement_receivable_cents"] == 0)
    check("readback retains fixture publisher and unknown actual intake and actual settlement",
          book["config"]["target"]["target"]["publisher"] == "wave16_local_research_fixture"
          and book["actual_historical_intake_at_utc"] is None
          and book["formal_admission"] is False and all(value is None for value in last["native_evidence"].values()))
    book_sha = sha(db)
    repeated = native_cli("deterministic_repeat_no_new_rows", "run")
    check("complete repeat and another process reopening keep the same DB hash",
          repeated["book"] == native_cli("reopen_completed_research_book", "read") == book
          and all(item["status"] == "REPLAYED" for item in repeated["actions"]) and sha(db) == book_sha)
    shutil.copyfile(HERE / "revision_01" / ENGINE, native_dir / "earlier_spx_candidate.py")
    edited = work / "edited_target_rehashed.sqlite3"
    edited_target = call("prior_read_accepts_recalculated_config_and_chain", [sys.executable, "-B", script,
                         "--changed-target", mirror, db, edited])
    check("test changed only the target time window and rebuilt all five records",
          edited_target["old_target_id"] == book["config"]["target"]["target_id"]
          and edited_target["changed_target_id"] != edited_target["old_target_id"]
          and edited_target["recomputed_events"] == 5)
    edited_sha = sha(edited)
    native_cli("fixed_read_refuses_fully_rehashed_target", "read", target=edited, status=1,
               reason="RESEARCH_FIXTURE_TARGET_ID_MISMATCH")
    native_cli("fixed_restart_refuses_fully_rehashed_target", "run", target=edited, status=1,
               reason="RESEARCH_FIXTURE_TARGET_ID_MISMATCH")
    check("rejection preserved the rejected copy and intact book bytes", sha(edited) == edited_sha and sha(db) == book_sha)
    baseline = call("both_original_paths_after_option", [sys.executable, "-B", script, "--control", mirror, db, "etf"])
    check("original stock plus five ETF books unaffected after adding option tables", baseline == control_0 and sha(db) == book_sha)
    stock_1 = call("independent_original_stock_reopen_after_option", [sys.executable, "-B", script, "--control", mirror, db, "stock"])
    check("actual WMT stock body remained exact", stock_1 == stock_0)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as state:
        rows = {table: state.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] for table in
                ("portfolio_runs", "portfolio_events", "option_runs", "option_events")}
        check("SQL integrity, six original runs and one separately stored SPX run",
              state.execute("PRAGMA quick_check").fetchone() == ("ok",)
              and rows == {"portfolio_runs": 6, "portfolio_events": 54, "option_runs": 1, "option_events": 5})
    check("real sources and all original mirrored 03 and policy files byte-identical",
          all(sha(PROJECT / path) == value for path, value in before.items())
          and all(sha(mirror / path) == value for path, value in before.items()
                  if path.startswith(str(NATIVE)) or path.startswith(str(USER_POLICY))
                  or path.startswith(str(POLICY_DEPS))))
    save(out / "native_research_book.json", book)
    save(out / "verification.json", {"status": "PASS", "checks": checks, "commands": commands, "source_seals": before,
                                     "sqlite_sha256": book_sha, "db_path": str(db), "counts": rows,
                                     "formal_refusal": json.loads(actual_refusal), "etf_control": control_0["etf"],
                                     "rehashed_target_control": edited_target})
    print(f"PASS {len(checks)} checks, {len(commands)} subprocesses, one 03 research entry; formal policy unchanged")


if __name__ == "__main__":
    if sys.argv[1] == "--control":
        operate_control(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4])
    elif sys.argv[1] == "--changed-target":
        replay_with_changed_target(*(Path(path) for path in sys.argv[2:]))
    else:
        main(sys.argv[1])
