"""Find and recheck the exact first daily/monthly pair after formal Wave32."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
WAVE32 = HERE.with_name("wave32_candidate")
ENTRY = HERE.with_name("wave31") / "preflight.py"
READBACK = LANES / "technical/after_wave21_next_pair_preview/preview.py"
ENTRY_SHA = "16e250920449f51cc674c009046521347c8899700cce0dfca9bc830d263ac950"
FORMAL = WAVE32 / "accepted_native_pair/FORMAL_POST.json"
FINAL = WAVE32 / "moderator_follow_candidate/moderator-after-technical196163-196419/FINAL_READBACK.json"
PAST = ("other39-daily6.63.2023", "month61.36.2017")
PAIR = ("other39-daily6.00.2024", "month61.43.2017")


def load(path, name, digest):
    assert sha256(path.read_bytes()).hexdigest() == digest, path
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def pair_proof(original, inherited, snapshot):
    report, day, month = inherited.verify_previous(original, snapshot)
    final_ref = original.pin(FINAL)
    final = original.read(FINAL)
    assert final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["formal_post"] == original.pin(FORMAL)
    assert final["repeat_added"] == 0 and final["job"] == FINAL.parent.name
    waited = original.read(FINAL.with_name("POST_WAIT.json"))
    assert waited["source"] == "ACTUAL_PARENT_WAIT" and type(waited["native_exit"]) is int and waited["native_exit"] == 0
    launched = original.read(original.checked(waited["launch"]))
    assert launched["pid"] == waited["pid"] and Path(waited["launch"]["path"]) == FINAL.with_name("POST_LAUNCH.json")
    assert waited["stdout"] == original.pin(FINAL.with_name("post.stdout"))
    assert waited["stderr"] == original.pin(FINAL.with_name("post.stderr"))
    raw = FINAL.with_name("post.stdout").read_text()
    reported = [row for line in raw.splitlines() if line.startswith("{")
                and (row := json.loads(line)).get("status") == "NATIVE_PAIR_FORMAL_READBACK_PASSED"]
    assert reported and reported[-1]["formal_post"] == final["formal_post"]
    assert original.pin(FINAL) == final_ref
    return report, day, month


def initial():
    origin = load(ENTRY, "_accepted_wave31_pair_preview", ENTRY_SHA).load_original()
    inherited = load(READBACK, "_accepted_previous_pair_readback",
                     "68f6c1f5feddfb0a7b8f40b973d778a6cf5a4b60e29d801504b02f1dbb62c72d")
    inherited.FORMAL, inherited.PAST = FORMAL, PAST
    origin.HERE, origin.PAIR_POST = HERE, FORMAL
    origin.verify_pair = lambda snapshot: pair_proof(origin, inherited, snapshot)
    return origin


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly"))
    args = parser.parse_args()
    assert __debug__
    original = initial()
    if args.action == "scan":
        return original.queue_scan()
    queue = original.baseline()
    assert (queue["daily"]["first_unposted"], queue["monthly"]["unowned_in_frozen_order"][0]) == PAIR
    return {"daily": original.daily_preflight, "monthly": original.monthly_preflight}[args.action]()


if __name__ == "__main__":
    main()
