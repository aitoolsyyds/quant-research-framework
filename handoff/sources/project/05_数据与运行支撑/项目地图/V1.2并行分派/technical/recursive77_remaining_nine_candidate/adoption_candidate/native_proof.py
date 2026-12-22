"""Read the exact five original supervisor terminals and their owned results."""
from hashlib import file_digest
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent
sys.path.insert(0, str(SOURCE))
from inventory import BATCHES, ELEVEN, ELEVEN_SHA, LOCK, need, raw_pin, read
import managed
import priority

RUNNER_SHA = "1bbe78f1f3a21b08b5a391338646ea5efec93f90605f75bffa5681758931b7ad"
CENSUS_KEYS, CENSUS_NATIVES, FIXED_SAMPLES = 33170, 310, 620
STATE = "PASS_FULL_BUCKET_KEYS_ORDERED_DEPENDENCIES_AND_INDEPENDENT_EMA_RSI_ONLY"
CHRONOLOGY = ("price77_55", "technical_198060", "cross26_tail", "cross26_whole", "fiscal126", "declaration")
BASE_FINAL = priority.PRICE / "FINAL_READBACK.json"


def digest(path):
    need(path.resolve() == path, "PRICE77_ADOPT_NONCANONICAL_RESULT_MEMBER")
    def shape(value):
        return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns

    with path.open("rb") as f:
        before = os.fstat(f.fileno())
        value = file_digest(f, "sha256").hexdigest()
        after = os.fstat(f.fileno())
    need(shape(before) == shape(after) == shape(path.stat()),
         "PRICE77_ADOPT_RESULT_MEMBER_CHANGED_DURING_READ")
    return {"bytes": before.st_size, "sha256": value}


def checked(ref, path):
    return read(path, ref)[1]


def zero(v):
    return type(v) is int and v == 0


def bounded_samples(report, expected):
    count = expected["target_natives"]
    finite, nonfinite = report["independent_numeric_cases"], report["independent_nonfinite_cases"]
    need(type(finite) is type(nonfinite) is int and finite >= 0 and nonfinite >= 0 and finite + nonfinite == 2 * count,
         "PRICE77_ADOPT_EXACT_INDEPENDENT_EMA_RSI_SAMPLE_COUNTS")
    need(report["status"] == STATE and report["bucket"] == expected["bucket"]
         and report["natives"] == count and report["keys"] == expected["keys"] == 107 * count and report["sources"] == 77
         and report["fullhistory"] is report["all77_independent_arithmetic"] is report["effects"] is False,
         "PRICE77_ADOPT_INDEPENDENT_RESULT_SCOPE_DRIFT")
    return finite, nonfinite


def output_refs(home, expected, natives, report, order, pid):
    commit_ref, commit = read(home / "bucket_commit.json")
    output = home / "run1"
    rref, result = read(output / "result.json")
    need(commit["bucket"] == expected["bucket"] and commit["status"] == "COMPLETE_MATCH"
         and commit["authority"] == order["sha256"] and commit["output_dir"] == str(output)
         and commit["result"] == {k: rref[k] for k in ("bytes", "sha256")}
         and result["pid"] == pid and result["planned_scope"] == "2020-12-31"
         and commit["keys"] == result["keys"] == expected["keys"]
         and result["key_sha256"] == expected["frozen_key_sha256"] and result["source_count"] == 77
         and result["components"] == 107 and result["native_count"] == len(natives)
         and result["states"] == report["states"] and sum(result["states"].values()) == result["keys"]
         and result["ordered_exact_leaf_count"] == report["ordered_leaf_positions"]
         and zero(result["original_source_reads"]) and zero(result["effect_calls"]) and not result["differences"]
         and result["parent_cache"] == {"mode": "PREPARED_WINDOW_ONE_PASS",
                                        "body_opens": len(expected["d74"]["prepared_parts"]),
                                        "bytes": expected["bytes_planned_first_consumer_pass"]},
         "PRICE77_ADOPT_ORIGINAL_COMMIT_RESULT_OR_INDEPENDENT_AGREEMENT_DRIFT")
    parts = result["outputs"]
    need([part["native"] for part in parts] == natives and len(natives) == len(set(natives)),
         "PRICE77_ADOPT_EXACT_NATIVE_RANGE_REQUIRED")
    members = commit["members"]
    expected_chunks = {f"{n}.jsonl.gz" for n in natives}
    need({name for name in members if name.endswith(".jsonl.gz")} == expected_chunks
         and all(Path(name).name == name for name in members)
         and {"result.json", "window.parquet", "window_manifest.json", "phase0_oracles.json", "read_ledger.jsonl",
              "cache_receipt.json", "started.json"} <= set(members),
         "PRICE77_ADOPT_ORIGINAL_MEMBER_SET_DRIFT")
    for part in parts:
        name = f'{part["native"]}.jsonl.gz'
        need(part["keys"] == 107 and part["path"] == str(output / name)
             and {k: part[k] for k in ("bytes", "sha256")} == members[name],
             "PRICE77_ADOPT_RESULT_CHUNK_PIN_OR_PATH_DRIFT")
    for name, pin in members.items():
        need(digest(output / name) == pin, "PRICE77_ADOPT_MEMBER_BYTES_DRIFT:" + name)
    return commit_ref, rref


def check_release(release, terminal, parent, earliest):
    need(priority.released(release, terminal["same_inode"])
         and release["native_parent_wait"] == terminal["parent_wait"] and release["accepted"] == terminal["accepted"],
         "PRICE77_ADOPT_WRONG_ORDERED_INODE_RELEASE")
    priority.ordered(earliest, parent["at"], release["acquired_at"], release["closed_at"])


def collect():
    code, _ = raw_pin(SOURCE / "managed.py", RUNNER_SHA)
    baseline_ref, baseline = priority.required(BASE_FINAL, "WAIT_FOR_ACTUAL_PRICE77_55_FORMAL_READBACK")
    need(baseline["status"] == "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
         and baseline["formal_written"] is True and (baseline["accepted_buckets"], baseline["accepted_keys"]) == (55, 243960),
         "PRICE77_ADOPT_WRONG_PRICE77_55_BASELINE")
    # Missing/failed producers are diagnosed before digesting any result body.
    controls = []
    for batch, targets in BATCHES.items():
        runner = managed.runtime(batch)
        wref, wait = priority.required(runner.BOARD / "WAIT.json", "WAIT_FOR_ACTUAL_PRICE77_PARENT:" + batch)
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
             "PRICE77_ADOPT_PRESERVE_FAILED_ACTUAL_PARENT:" + batch)
        rref, release = priority.required(runner.BOARD / "SAME_INODE_RELEASE.json",
                                          "WAIT_FOR_ACTUAL_PRICE77_RELEASE:" + batch)
        terminal = runner.final_readback()
        need(terminal["status"] == "PASS_PRICE77_REMAINING_BATCH_ACTUAL_TERMINAL"
             and terminal["parent_wait"] == wref and terminal["formal_written"] is False
             and [row["bucket"] for row in terminal["accepted"]] == list(targets),
             "PRICE77_ADOPT_EXACT_MANAGED_TERMINAL_REQUIRED:" + batch)
        controls.append((batch, runner, terminal, wait, rref, release))
    _, freeze = read(ELEVEN)
    raw_pin(ELEVEN, ELEVEN_SHA)
    wanted = {row["bucket"]: row for row in freeze["buckets"]}
    output_rows, batches, common, previous = [], [], None, None
    for batch, runner, terminal, wait, rref, release in controls:
        stage = checked(terminal["stage"], runner.STAGE)
        order = checked(terminal["order"], runner.ORDER)
        chain = stage["input"]["predecessor_old_pair"]
        upstream = {key: chain[key] for key in CHRONOLOGY}
        lease = read(runner.BOARD / "LEASE.json")[1]
        need(chain["price77_55"]["final"] == baseline_ref and upstream == (common or upstream)
             and stage["input"]["scope"]["endpoint"] == "2020-12-31"
             and stage["input"]["scope"]["full_history"] is False
             and order["previous_real_release"] == chain["same_inode_release"]
             and terminal["same_inode"] == chain["same_inode"],
             "PRICE77_ADOPT_CHAIN_SOURCE_OR_SCOPE_DRIFT:" + batch)
        if previous:
            need(chain["prior_nine_batch"] == previous["terminal"] and chain["same_inode_release"] == previous["release"]
                 and chain["closed_at"] == previous["closed_at"],
                 "PRICE77_ADOPT_BATCHES_NOT_IN_EXACT_RELEASE_ORDER:" + batch)
        else:
            need(chain["same_inode_release"] == chain["fiscal126"]["same_inode_release"],
                 "PRICE77_ADOPT_FIRST_BATCH_MISSING_FISCAL126_RELEASE")
        priority.ordered(chain["closed_at"], lease["at"])
        check_release(release, terminal, wait, lease["at"])
        frozen_scope_ref = stage["input"]["approved_sources"]["c96_scope_and_readplan"]
        expected_ref = freeze["references"]["c96_scope_and_readplan"]
        need(frozen_scope_ref == expected_ref, "PRICE77_ADOPT_SCOPE_PIN_DRIFT")
        scope = checked(expected_ref, Path(expected_ref["path"]))
        by_bucket = {obj["bucket"]: [r["native"] for r in obj["targets"]] for obj in scope["buckets"]}
        for item in terminal["accepted"]:
            number = item["bucket"]
            expected = wanted[number]
            own = runner.BOARD / f"bucket_{number:02d}"
            arun = checked(item["wait"], own / "WAIT.json")
            bind = checked(item["independent"], own / "INDEPENDENT_REVIEW.json")
            report = bind["result"]
            need(checked(arun["launch"], own / "LAUNCH.json")["parent_pid"] == wait["pid"]
                 and raw_pin(own / "native.log")[0] == arun["stdout"] and bind["native_wait"] == item["wait"]
                 and zero(arun["native_exit"]) and zero(bind["actual_exit"]),
                 "PRICE77_ADOPT_REAL_CHILD_A_B_REQUIRED")
            finite, nonfinite = bounded_samples(report, expected)
            bdir = runner.BUCKETS / f"bucket_{number:02d}"
            pref, result = output_refs(bdir, expected, by_bucket[number], report, terminal["order"], arun["pid"])
            output_rows.append(item | {"finite": finite, "nonfinite": nonfinite, "natives": len(by_bucket[number]),
                                       "commit": pref, "result": result})
        previous = {"batch": batch, "terminal": terminal, "release": rref, "closed_at": release["closed_at"]}
        batches.append(previous)
        common = upstream
    summary = summarize(output_rows)
    return {"runner": code, "baseline_55": baseline_ref, "prior": common, "batches": batches, "rows": output_rows,
            "same_inode": previous["terminal"]["same_inode"], "same_inode_release": previous["release"],
            "closed_at": previous["closed_at"]} | summary


def summarize(rows):
    scope = [b for targets in BATCHES.values() for b in targets]
    summary = {key: sum(row[key] for row in rows) for key in ("keys", "natives", "finite", "nonfinite")}
    need([row["bucket"] for row in rows] == scope and len({row["commit"]["path"] for row in rows}) == len(scope)
         and (summary["keys"], summary["natives"], summary["finite"] + summary["nonfinite"]) ==
         (CENSUS_KEYS, CENSUS_NATIVES, FIXED_SAMPLES),
         "PRICE77_ADOPT_EXACT_NINE_KEYS_AND_620_INDEPENDENT_CASES_REQUIRED")
    return summary
