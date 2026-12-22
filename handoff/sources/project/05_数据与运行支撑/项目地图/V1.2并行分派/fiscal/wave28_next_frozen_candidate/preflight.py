"""Read only the next frozen D111 pair and its accepted predecessor."""

from contextlib import closing
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sqlite3
import sys
from types import FunctionType


HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.with_name("wave27_next_frozen_candidate")
SOURCE = PREVIOUS / "preflight.py"
SOURCE_SHA256 = "45333d5c20f43f79ac24151ce3f68ba8c9244b26de1bcb2ee0f99fbe22b69c91"
if sha256(SOURCE.read_bytes()).hexdigest() != SOURCE_SHA256:
    raise ValueError("Wave27 preflight source has changed")
spec = spec_from_file_location("_wave27_frozen_contract", SOURCE)
previous = module_from_spec(spec)
spec.loader.exec_module(previous)
P, require, bound = previous.P, previous.require, previous.bound
W = previous.W

MONTH = {
    "202010": (406458, "2020-10-30", "2020-11-02T21:00:01+00:00"),
    "202011": (411804, "2020-11-30", "2020-12-01T21:00:01+00:00"),
}
PERIODS = list(MONTH)
SCOPE = "fiscal162.202010.202011"
KEYS = sum(month[0] for month in MONTH.values())
BASE = (130, 50102712)


def official_prior():
    require(not (W.JOURNAL / "active.json").exists(), "Concurrent formal change in progress")
    books = {name: P.pin(W.CONTROL / name) for name in W.BOOKS}
    axis = bound(books[W.BOOKS[0]])["FISCAL162_formal_axis_current"]
    accepted = set(axis["accepted_periods"])
    index = bound(books[W.BOOKS[2]])["pairs"]
    final_pin = P.pin(PREVIOUS / "adoption_candidate/FINAL_READBACK.json")
    final = bound(final_pin)
    formal, parent, native, post, release = (
        bound(final[name]) for name in
        ("formal_receipt", "native_wait", "native_readback", "post_wait", "same_inode_release")
    )
    fiscal_events = [row for line in (W.CONTROL / W.BOOKS[1]).read_bytes().splitlines()
                     if (row := json.loads(line)).get("task_id") in {previous.SCOPE, SCOPE}]
    require((len(accepted), axis["accepted_keys"]) == BASE
            and set(previous.PERIODS) <= accepted and not accepted.intersection(PERIODS)
            and previous.SCOPE in index and SCOPE not in index
            and final["status"] == "WAVE27_FISCAL130_READBACK" and final["scope"] == previous.SCOPE
            and fiscal_events == [final["formal_event"]]
            and (formal["official_months"], formal["official_keys"], formal["repeat_added"]) == (*BASE, 0)
            and (parent["native_exit"], native["parent_exit_code"], post["exit"]) == (0, 0, 0)
            and post["source"] == parent["source"] == "ACTUAL_PARENT_WAIT"
            and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and release["acquired"] is release["closed"] is True
            and release["native_parent_wait"] == final["native_wait"]
            and native["release"] == final["same_inode_release"], "Missing accepted Wave27 custody")
    for role, phase in native["native"].items():
        wait = bound(phase["wait"])
        require(wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["pid"] == phase["pid"]
                and wait["exit_code"] == phase["exit_code"] == 0 and phase["ppid"] == parent["pid"],
                "Missing original Wave27 " + role)
    require(set(native["native"]) == {"compute", "check"}, "Missing original A/B result")
    return books, accepted, final_pin


def next_queue(accepted, baseline):
    previous_queue = baseline["queue"]
    revision = bound(previous_queue["revision"])
    current, old = (bound(revision[key]) for key in ("config", "original_config"))
    changed = revision["changed79"]
    order = [task["id"] for task in current["tasks"] if task["id"] in changed]
    old_order = [task["id"] for task in old["tasks"] if task["id"] in changed]
    index = order.index(SCOPE)
    first_missing = next(task for task in order if not set(task.split(".")[1:]) <= accepted)
    require(order == old_order and len(set(order)) == 79 and index == 48
            and order[index - 1] == previous.SCOPE and first_missing == SCOPE,
            "Not the first unaccepted original fiscal pair")
    task, = [task for task in current["tasks"] if task["id"] == SCOPE]
    with closing(sqlite3.connect((P.LIVE / "pipeline.sqlite3").as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        scheduler = dict(db.execute("SELECT * FROM tasks WHERE id=?", (SCOPE,)).fetchone())
    attempt = P.LIVE / "attempts" / SCOPE
    output, = map(Path, task["outputs"])
    require((scheduler["identity"], scheduler["state"], scheduler["phase"]) ==
            (changed[SCOPE]["new"], "pending", "compute")
            and scheduler["compute_attempts"] == scheduler["check_attempts"] == scheduler["calculated"] == 0
            and all(scheduler[key] is None for key in ("pid", "claim_token", "receipt", "result_identity"))
            and task["resume_policy"] == "fresh_only" and task["max_attempts"] == 1 and not task["dependencies"]
            and output == P.ADAPTER / "runs" / SCOPE and output.resolve() == output
            and attempt.resolve() == attempt and not output.exists() and not attempt.exists(),
            "Fiscal owner or attempts changed")
    inputs = [P.pin(Path(item["path"])) for item in task["inputs"]]
    require(all(want.items() <= pin.items() for want, pin in zip(task["inputs"], inputs, strict=True)),
            "Frozen queue metadata changed")
    prior, = [row for row in bound(previous_queue["prior_all79_metadata"])["results"] if row["scope"] == SCOPE]
    require(prior["keys"] == KEYS and prior["ready"] == dict.fromkeys(PERIODS, inputs[-1]),
            "Frozen ALL79 sample release changed")
    return {"ordinal": index + 1, "previous": order[index - 1], "following": order[index + 1],
            "config": revision["config"], "revision": previous_queue["revision"], "task": task,
            "scheduler": scheduler, "inputs": inputs, "output": str(output), "attempt": str(attempt)}


def main():
    sys.addaudithook(W.guard)
    books, accepted, final = official_prior()
    baseline_pin = P.pin(PREVIOUS / "ACTUAL_PREFLIGHT.json")
    baseline = bound(baseline_pin)
    queue = next_queue(accepted, baseline)
    original = W.older.native
    rebind = FunctionType(original.__code__,
                          original.__globals__ | {"SCOPE": SCOPE, "PERIODS": PERIODS, "KEYS": KEYS, "MONTH": MONTH})
    anchor, licenses, native = rebind()
    a, b = native["A_metadata"], native["B_metadata"]
    argv = native["native_preflight"]["argv"]
    launch = [argv[0], "-B", "-u", argv[2]]
    tail = [SCOPE, *argv[5:]]
    require(queue["task"]["command"] == launch + ["compute", *tail, queue["output"]]
            and queue["task"]["check_command"] == launch + ["check", *tail]
            and a["frozen_members"] == baseline["A_metadata"]["frozen_members"]
            and a["source_body_reads"] == b["oracle_body_reads"] == 0
            and b == baseline["B_metadata"], "Actual A/B preflight disagrees with frozen scope or queue")
    require(books == {name: P.pin(W.CONTROL / name) for name in W.BOOKS}
            and not (W.JOURNAL / "active.json").exists(), "Formal snapshot changed during verification")
    print(json.dumps({"status": "WAVE28_NATIVE_READ_ONLY_PREFLIGHT_PASSED",
                      "scope": SCOPE, "periods": PERIODS, "keys": KEYS,
                      "independent_fixed_samples": sum(row["independent"]["keys"] for row in native["per_month"].values()),
                      "formal_now": BASE, "conditional_after_acceptance": (132, BASE[1] + KEYS),
                      "previous_actual_formal": final, "formal_books": books, "queue": queue,
                      "previous_frozen_baseline": baseline_pin, "approved_source_anchor": anchor,
                      "license_receipts": licenses,
                      "production_started": False, "lock_opened": False, "formal_written": False, **native},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
