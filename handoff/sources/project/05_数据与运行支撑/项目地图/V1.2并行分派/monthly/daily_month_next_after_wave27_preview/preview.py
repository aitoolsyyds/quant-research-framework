"""Run the original daily and monthly plan-only entries after the last posted pair."""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
PREVIOUS = MONTHLY / "daily_month_next_after_wave26_board_recovery"
FORMAL = PREVIOUS / "adoption_candidate/FORMAL_POST.json"
FINAL = PREVIOUS / "adoption_candidate/FINAL_READBACK.json"
PAST = ("other39-daily6.01.2024", "month61.31.2018")
NEXT = ("other39-daily6.02.2024", "month61.33.2018")


def load(path, label, digest):
    assert sha256(path.read_bytes()).hexdigest() == digest, path
    spec = spec_from_file_location(label, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def prior_acceptance(runner, verifier, snapshot):
    formal = runner.pin(FORMAL)
    final = runner.pin(FINAL)
    assert formal["sha256"] == "8e822339bec24453a01738e41296a14c27949a652ad26819857b96fcfab81584"
    assert final["sha256"] == "3f957b8f783cceb0c28e66128b89acfd3b973cbe8cb109fac8f1d390496a3d15"
    receipt = runner.read(FINAL)
    assert receipt["formal_post"] == formal and receipt["scope"] == list(PAST)
    assert receipt["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and receipt["repeat_added"] == 0
    wait = runner.read(runner.checked(receipt["post_wait"]))
    assert wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
    assert runner.read(runner.checked(wait["launch"]))["pid"] == wait["pid"]
    rows = runner.checked(wait["stdout"]).read_text().splitlines()
    runner.checked(wait["stderr"])
    published = [json.loads(line) for line in rows if line.startswith("{")]
    assert any(row["status"] == receipt["status"] and row["formal_post"] == formal for row in published)
    result = verifier.verify_previous(runner, snapshot)
    current = runner.R.LOCK.stat()
    released = runner.read(runner.checked(receipt["same_inode_release"]))
    assert result[0]["same_inode_release"] == receipt["same_inode_release"]
    assert (current.st_dev, current.st_ino) == (released["device"], released["inode"])
    return result


def bind_plan_metadata(original, guard, queue, owner):
    source = load(PREVIOUS / "pair_handoff.py", "_previous_pair_handoff",
                  "ab5c1d8182066face69065643ae149d4d92a0bc7d8833fdebdc210e72dc24659")
    snapshot = original.H.raw_formal()
    queue_ref = original.pin(owner / "QUEUE_SCAN.json")
    refs = {role: original.pin(owner / name) for role, name in
            (("daily", "DAILY_PREFLIGHT.json"), ("monthly", "MONTH_PREFLIGHT.json"))}
    daily, month = (original.read(original.checked(ref)) for ref in refs.values())
    day = daily["frozen"]
    control = original.read(original.checked(month["control"]))
    month_scope = control["month"]
    year = original.read(original.checked(month_scope["year_readset"]))
    assert (daily["scope"], month["scope"]) == NEXT and daily["queue"] == month["queue"] == queue_ref
    assert queue["daily"]["original_first_ordinal"] == 199
    assert queue["daily"]["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
    assert not queue["monthly"]["retained"]["read_only_adoption_candidates"]
    assert (day["keys"], day["samples"], day["frame_count"]) == (69360, 72, 1072)
    assert (month_scope["keys"], month_scope["samples"]) == (24705, 1464)
    assert month["frozen_B"] == year["frozen_B_states"]
    reads = {name: year[name] for name in ("prepared_payloads", "public_references", "B_payloads")}
    day_inputs = {ref["path"]: ref for ref in day["input_refs"]}
    month_inputs = {ref["path"]: ref for group in reads.values() for ref in group}
    calendar = day["calendar"]
    assert day_inputs.keys() & month_inputs.keys() == {calendar["path"]}
    assert day_inputs[calendar["path"]] == month_inputs[calendar["path"]] == calendar
    assert not {ref["path"] for ref in day["cache"]} & month_inputs.keys()
    metadata = {"daily_prepared": [guard.check_stat(ref) for ref in day["cache"]]}
    metadata.update({"monthly_" + name: [guard.check_stat(ref) for ref in group] for name, group in reads.items()})
    assert day["mask_and_targets"]["verified_prepared_parquet_hashes"] == day["mask_and_targets"]["raw_archive_reads"] == 0
    assert month["admission"]["body_open_count"] == 0 and month["raw_quotes_opened"] is month["payload_rows_decoded"] is False
    assert daily["original_plan"]["installed_exit"]["exit"] == 0
    inert = original.read(original.checked(control["native_empty_plan"]))
    assert inert["inert_child_exit"] == 78
    shared = source.inode(source.LOCK)
    private = source.inode(Path(month_scope["private_lock"]))
    assert (shared["device"], shared["inode"]) != (private["device"], private["inode"])
    assert not source.openers(Path(private["path"]))
    resources = source.resources(day, control)
    shared_openers = source.openers(source.LOCK)
    assert snapshot == original.H.raw_formal() and shared == source.inode(source.LOCK)
    return {
        "status": "EXACT_NEXT_DAILY_MONTH_ORIGINAL_PLANS_VERIFIED_READ_ONLY",
        "at": datetime.now(timezone.utc).isoformat(),
        "queue": queue_ref,
        "plans": refs,
        "daily": {"scope": NEXT[0], "keys": day["keys"], "fixed_samples": day["samples"], "frames": day["frame_count"]},
        "monthly": {"scope": NEXT[1], "keys": month_scope["keys"], "fixed_samples": month_scope["samples"]},
        "prior_formal": original.pin(FINAL),
        "books_observed": original.formal_pins(snapshot),
        "shared_public_calendar": calendar,
        "licensed_payload_metadata": metadata,
        "shared_lock": shared,
        "observed_shared_openers": shared_openers,
        "monthly_private_lock": private,
        "resources": resources,
        "production_admission_pending": True,
        "production_started": False,
        "formal_written": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly", "handoff"))
    parser.add_argument("--run", help="New evidence subdirectory for a later book snapshot")
    args = parser.parse_args()
    assert __debug__ and sys.flags.isolated and sys.flags.dont_write_bytecode
    owner = HERE
    if args.run:
        assert Path(args.run).name == args.run and args.run not in (".", "..")
        owner = HERE / args.run
        assert owner.resolve() == owner
        if args.action == "scan":
            owner.mkdir()
        else:
            assert owner.is_dir()
    loader = load(MONTHLY / "wave31/preflight.py", "_next_pair_queue",
                  "16e250920449f51cc674c009046521347c8899700cce0dfca9bc830d263ac950")
    verifier = load(MONTHLY.parent / "technical/after_wave21_next_pair_preview/preview.py", "_next_pair_verify",
                    "68f6c1f5feddfb0a7b8f40b973d778a6cf5a4b60e29d801504b02f1dbb62c72d")
    guard = load(PREVIOUS / "preflight.py", "_next_pair_read_guard",
                 "efd0bbee5819ae3b9414bd06ab1f646908f0b76abbcd89b45d77dabbf602d403")
    guard.HERE = owner
    original = loader.load_original()
    original.HERE, original.PAIR_POST = owner, FORMAL
    verifier.FORMAL, verifier.PAST = FORMAL, PAST
    original.verify_pair = lambda snapshot: prior_acceptance(original, verifier, snapshot)
    if args.action == "scan":
        guard.read_guard(set())
        return original.queue_scan()

    queue = original.baseline()
    original.verify_pair(original.H.raw_formal())
    assert (queue["daily"]["first_unposted"], queue["monthly"]["unowned_in_frozen_order"][0]) == NEXT
    if args.action == "handoff":
        guard.read_guard(set())
        result = bind_plan_metadata(original, guard, queue, owner)
        print(json.dumps(original.seal(owner / "HANDOFF.json", result), ensure_ascii=False))
        return
    if args.action == "daily":
        ready = original.S.FROZEN / NEXT[0] / "execution_v1/READY.json"
        plan = original.read(original.checked(original.read(ready)["first_bucket_plan"]))
        calendar, mask = (Path(plan[key]["path"]) for key in ("calendar", "qual_npz"))
        assert calendar.name == "XNAS_alias_schedule_1971_2026.csv.gz"
        assert plan["calendar"]["sha256"] == "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14"
        assert mask.name == "roster.npz" and mask.parent.name == "2024"
        guard.read_guard({calendar, mask})
        guard.metadata_day(original, owner)
        return original.daily_preflight()
    guard.read_guard({original.monthly.ELIGIBILITY})
    guard.metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    main()
