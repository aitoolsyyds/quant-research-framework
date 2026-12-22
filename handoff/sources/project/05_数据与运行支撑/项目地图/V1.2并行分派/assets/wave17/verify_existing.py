"""Check archived stock, ETF and option behavior using a fresh candidate mirror."""
import argparse
from pathlib import Path
import json
import shutil
import subprocess
import sys

from verify import ENV, LANES, NATIVE, PORTAL, PROJECT, WAVE, digest, json_file, utc_now

DOMAIN = PORTAL / "domains"
CONTROL = LANES.parent / "V1.2中控联调"
STOCK = CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2"
ETF_DIR = LANES / "assets/wave16"
RESEARCH = LANES / "research/wave4"
LEGACY = LANES / "execution/wave16"
OCT = LANES / "assets/wave8"


def checks(out):
    root = out / "mirror"
    shutil.copytree(WAVE / "mirror", root, ignore=shutil.ignore_patterns(".git", "__pycache__"))
    portal = root / PORTAL
    frozen = {}
    commands = []

    def copy(rel, *, from_root=PROJECT):
        src, dst = from_root / rel, root / rel
        before = digest(src.read_bytes())
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        assert digest(dst.read_bytes()) == before
        frozen[src] = before
        return dst

    def copy_ref(ref):
        got = copy(Path(ref["path"]))
        assert digest(got.read_bytes()) == ref["sha256"]
        return got

    def run(label, args, *, code=0, reason=None):
        argv = [sys.executable, *map(str,args)]
        result = subprocess.run(argv, cwd=portal, env=ENV, capture_output=True, text=True, timeout=25)
        (out / f"{label}.stdout").write_text(result.stdout)
        if result.stderr:
            (out / f"{label}.stderr").write_text(result.stderr)
        commands.append({"case": label, "argv": argv, "cwd": str(portal), "exit": result.returncode})
        assert result.returncode == code, (label, result.stdout, result.stderr)
        body = json.loads(result.stdout)
        if reason:
            assert body.get("reason") == reason, (label, body)
        return body

    stock = json.loads(copy(STOCK / "Mom12m_report.json").read_bytes())
    stock_run = stock["history"]["run"]
    for filename in ("policies.sqlite3", "admitted_history.sqlite3"):
        copy(STOCK / "state" / filename)
    catalog = json.loads((root / DOMAIN / "user_config/research_packets.json").read_bytes())
    row = catalog["packets"][stock_run["research_packet"]["packet_sha256"]]
    for key in ("packet", "controller_history_receipt"):
        copy_ref(row[key])
    state = root / STOCK / "state"
    native = run("archived_stock_03", ("-m","domains.user_config.replay","--policy-db",state/"policies.sqlite3","read",
                                      "--run-id",stock_run["source_run_id"]))
    assert native["book"] == stock["history"]["original_ledger"]
    pub = run("archived_stock_04_republish", ("-m", "domains.historical_performance.admitted", "--state-dir", state,
              "publish", "--source-run-id", stock_run["source_run_id"], "--event-upper-seq", stock_run["event_upper_seq"],
              "--experiment-id", stock_run["strategy_id"], "--policy-scope", stock_run["policy_scope"]))
    assert pub == stock

    record = run("isolated_etf_grant_setup", ("-c",
        "import sys; from pathlib import Path; sys.path.insert(0,sys.argv[1]); from test_grants import setup; "
        "setup(Path(sys.argv[2]),Path(sys.argv[3]))", PROJECT/ETF_DIR, root, out/"etf_state/policies.sqlite3"))
    etf_state = out/"etf_state"
    etf_summary = {}
    for case, expect, fees, upper in [("one-period","401.49","1.51",3), ("three-periods","1015.73","4.52",7)]:
        p = record["cases"][case]
        admission = run(f"{case}_ETF_03_actual_start", ("-m","domains.user_config.replay","--policy-db",etf_state/"policies.sqlite3",
                        "start","--policy-scope","etf","--packet",root/p["path"],"--packet-sha256",p["sha256"],
                        "--capital","400" if case == "one-period" else "1000"))
        run_id = admission["admission"]["run_id"]
        pub = run(f"{case}_ETF_04", ("-m","domains.historical_performance.admitted","--state-dir",etf_state,
                  "publish","--source-run-id",run_id,"--event-upper-seq",upper,
                  "--experiment-id","ETF-ISOLATED-TEST:"+case,"--policy-scope","etf"))
        report = pub["history"]["performance"]
        assert (report["closing_nav"], report["fees"], pub["reconciled_fills"]) == (expect, fees, 2)
        etf_summary[case] = {"closing_nav": expect, "fees": fees, "run_id": run_id}

    # Use the unchanged preview catalogs and their actual archived book, input and report hashes.
    hp = DOMAIN / "historical_performance"
    for case, cat in (("spx-cash","asset_research_sources.json"), ("spy-physical","asset_research_sources.json"),
                      ("spx-20231020-put","asset_research_spx_oct.json")):
        catalog = json.loads((root / hp / cat).read_bytes())
        copy_ref(catalog["replay_receipt"])
        entry = catalog["sources"][case]
        for key in ("book","sqlite","projection","report"):
            if entry.get(key):
                copy_ref(entry[key])
    for rel in (RESEARCH/"build_inputs.py", RESEARCH/"spy_close_evidence.py",
                RESEARCH/"moderator_recheck/evidence.json", RESEARCH/"moderator_recheck/verification.json",
                LEGACY/"policy.json", OCT/"fixture/evidence.json", OCT/"fixture/source_audit.json"):
        copy(rel)
    for base in (LEGACY/"moderator_recheck/fixtures", OCT/"fixture"):
        for path in (PROJECT/base).glob("*.json"):
            copy(path.relative_to(PROJECT))
    sep_db = root / LANES / "execution/wave17/wave17_september.sqlite3"
    sep_db.parent.mkdir(parents=True)
    oct_db = root / OCT / "wave17_october.sqlite3"
    for series, db in [("spx-20230915-call", sep_db), ("spx-20231020-put", oct_db)]:
        spx = (root/NATIVE/"historical_spx_research.py","--db",db,"--series",series)
        original = run(series+"_legacy_03_replay", (*spx,"run"))
        reopened = run(series+"_legacy_03_reopen", (*spx,"read"))
        assert not original["formal_admission"] and original["book"] == reopened
        assert reopened["events"][-1]["kind"] == "cash_delivery"
        assert reopened["events"][-1]["native_evidence"]["actual_cash_posting_at_utc"] is None
    (out/"preview_state").mkdir()
    caps = {}
    for case in ("spx-cash","spx-20231020-put"):
        pub = run(case+"_legacy_04_preview", ("-m","domains.historical_performance.asset_research",
                        "--state-dir",out/"preview_state","publish-preview","--case",case))
        ledger = run(case+"_legacy_04_read", ("-m","domains.historical_performance.asset_research",
                     "--state-dir",out/"preview_state","read","--case",case))
        caps[case] = {"closing_nav": ledger["data"]["report"]["closing_nav"], "report_id": ledger["data"]["report"]["report_id"]}
    original_case = json.loads((root/hp/"asset_research_sources.json").read_bytes())["sources"]["spy-physical"]
    physical = root/original_case["sqlite"]["path"]
    local_spy = root / RESEARCH / "wave17_spy_readonly.sqlite3"
    shutil.copy2(physical, local_spy)
    spy = run("physical_SPY_03_reopen",(root/RESEARCH/"option_replay.py", local_spy,"spy","snapshot"))
    assert spy["unresolved_expiries"] == 1 and spy["settlement_receivable_usd"] == "0.00"
    run("physical_SPY_04_unresolved", ("-m","domains.historical_performance.asset_research",
         "--state-dir",out/"preview_state","publish-preview","--case","spy-physical"),
         code=2,reason="PHYSICAL_EXPIRY_UNRESOLVED")
    assert all(digest(path.read_bytes()) == expected for path,expected in frozen.items())
    json_file(out/"regression.json", {"status":"PASS_EXISTING_ASSET_REGRESSIONS","commands":commands,
              "stock_report_id":stock["history"]["performance"]["report_id"], "etf":etf_summary,
              "spx":caps, "spy_unresolved": spy["unresolved_expiries"],
              "project_sources_unchanged":{str(p):h for p,h in frozen.items()}})
    print(f"PASS {len(commands)} existing-path subprocess calls.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output.resolve()
    assert out.parent == WAVE
    out.mkdir(exist_ok=False)
    checks(out)
