"""Re-run the existing asset research programs in a new, local-only workspace."""
import argparse
from hashlib import file_digest
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MAP = Path("05_数据与运行支撑/项目地图")
LANES = MAP / "V1.2并行分派"
RESEARCH = LANES / "research"
PHYSICAL = LANES / "execution/wave7"
CONTROL = MAP / "V1.2中控联调"
EXECUTION = Path("03_风控与交易执行/V1.2自有模拟")
DATA = Path("因子研究与量化选股/研究数据")


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def stage(root):
    code = [
        *(RESEARCH / "wave2" / name for name in ("build_inputs.py", "verify_inputs.py")),
        *(RESEARCH / "wave3" / name for name in ("etf_ledger.py", "option_intake.py", "verify_wave3.py")),
        *(RESEARCH / "wave4" / name for name in ("build_inputs.py", "option_replay.py", "verify_replay.py")),
        PHYSICAL / "physical_expiry.py",
        CONTROL / "historical_market_benchmark.py",
        EXECUTION / "historical_portfolio.py",
        EXECUTION / "paper_ledger.py",
    ]
    for path in code:
        destination = root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, destination)
        check(sha(PROJECT / path) == sha(destination), f"CODE_COPY_MISMATCH {path}")
    sources = [
        RESEARCH / "wave2/run",
        RESEARCH / "wave2/sources",
        RESEARCH / "wave3/run/option_quote_intake.json",
        RESEARCH / "wave4/sources",
        RESEARCH / "wave4/moderator_recheck",
        PHYSICAL / "public_terms.json",
        CONTROL / "historical_market_benchmark.json",
        DATA / "Sharadar全历史_2026-12-01/clean",
        DATA / "纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz",
    ]
    for path in sources:
        destination = root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.symlink_to(PROJECT / path)
    environment = PROJECT / ".venv-qlib"
    python = root / "bin/python"
    python.parent.mkdir()
    python.symlink_to(environment / "bin/python")
    shutil.copyfile(environment / "pyvenv.cfg", root / "pyvenv.cfg")
    (root / "lib").symlink_to(environment / "lib", target_is_directory=True)
    return python, {str(path): sha(root / path) for path in code}


def replay(root):
    python, code = stage(root)
    commands = []

    def run(program, *args, code=0):
        command = [str(python), "-B", str(program), *map(str, args)]
        process = subprocess.run(command, cwd=root, capture_output=True, text=True, timeout=120)
        commands.append(dict(argv=command, exit_code=process.returncode, stdout=process.stdout, stderr=process.stderr))
        write(root / "commands.json", commands)
        check(process.returncode == code, f"{program}: {process.stdout}\n{process.stderr}")
        return json.loads(process.stdout) if process.stdout.lstrip().startswith("{") else None

    wave3, wave4 = (RESEARCH / name for name in ("wave3", "wave4"))
    wave2_inputs = root / RESEARCH / "wave2/acceptance"
    wave2_inputs.mkdir()
    for name in ("etf_for_03.json", "option_market_sample.json"):
        shutil.copyfile(PROJECT / RESEARCH / "wave2/run" / name, wave2_inputs / name)
    run(RESEARCH / "wave2/verify_inputs.py", wave2_inputs)
    run(wave3 / "verify_wave3.py", "--run-name", "acceptance")
    run(wave4 / "verify_replay.py", "--run-name", "acceptance")
    results = {
        folder.name: read(root / folder / "acceptance/verification.json")
        for folder in (RESEARCH / "wave2", wave3, wave4)
    }

    physical = PHYSICAL / "physical_expiry.py"
    book = root / PHYSICAL / "historical.sqlite3"
    args = ("--db", book, "historical-reference")
    run(physical, *args, "init")
    previous = run(physical, *args, "history")
    assert all(value is None for value in previous["config"]["account_native_evidence"].values())
    for kind, reason in {
        "exercise_confirmed": "ACCOUNT_PRIMARY_EVIDENCE_MISSING",
        "deliver_shares": "ACCOUNT_PRIMARY_EVIDENCE_MISSING",
        "cash_delivery": "PHYSICAL_SETTLEMENT_CANNOT_POST_INTRINSIC_CASH",
        "assignment_confirmed": "LONG_CALL_CANNOT_ACCEPT_SHORT_ASSIGNMENT",
    }.items():
        request = root / f"spy_{kind}_probe.json"
        event = {"event_id": kind, "kind": kind, "at": "2023-09-19T21:00:00Z"}
        if kind in {"exercise_confirmed", "deliver_shares"}:
            event["proof_id"] = "probe_no_account_record"
        write(request, event)
        denied = run(physical, *args, "advance", "--event", request, code=2)
        check(denied["reason"] == reason, f"UNEXPECTED_SPY_REFUSAL: {denied}")
    write(root / "spy_physical_history.json", previous)
    check(previous == run(physical, *args, "history"), "PHYSICAL_BOOK_CHANGED_AFTER_REJECTIONS")
    state = previous["latest"]["state"]
    check(state["unresolved_contracts"] == 1 and state["shares"] == 0 and state["nav_cents"] is None
          and state["settlement_receivable_cents"] == 0 and state["cash_cents"] == 935300, "SPY_INVENTED_OUTCOME")

    comparisons = {}
    for folder, files in (
        (wave3, ("research_spy.sqlite3", "reopen_before_pay.json", "reopen_after_pay.json")),
        (wave4, ("evidence.json", "option_research.sqlite3", "spx_post_retry_readback.json",
                 "spy_pending_after_reopen.json", "manual_reconciliation.json")),
    ):
        for name in files:
            original = PROJECT / folder / "run" / name
            fresh = root / folder / "acceptance" / name
            comparisons[str(folder / "acceptance" / name)] = {
                "original": sha(original), "replay": sha(fresh), "identical": sha(original) == sha(fresh),
            }
    check(all(row["identical"] for row in comparisons.values()), "REPLAY_DIFFERS_FROM_PRIOR")
    write(root / "replay_receipt.json", {"code_sha256": code, "benchmarks": comparisons,
                                        "results": {key: row["status"] for key, row in results.items()},
                                        "physical_latest": state})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("run_name")
    args = cli.parse_args()
    check(re.fullmatch(r"[A-Za-z0-9_-]+", args.run_name), "INVALID_RUN_NAME")
    root = HERE / args.run_name
    root.mkdir()
    replay(root)


if __name__ == "__main__":
    main()
