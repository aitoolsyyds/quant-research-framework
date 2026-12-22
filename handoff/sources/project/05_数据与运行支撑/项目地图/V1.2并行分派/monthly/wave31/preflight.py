"""Find and preflight the first unowned daily/monthly pair after Wave30."""
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.with_name("wave30")
ACCEPTED = PREVIOUS / "accepted_native_pair"
FORMAL = ACCEPTED / "FORMAL_POST.json"
SCOPES = ("other39-daily6.61.2023", "month61.31.2017")
ORIGINAL_SHA = "42e0c4b2ed4a9d1872595b61d8658868fcc9abf46cbafab5ba4ba1cf9a616635"


def sealed(ref, path=None):
    if path is not None:
        assert Path(ref["path"]) == path
    return original.W.checked(ref)


def verify_previous(formal):
    pin = original.pin
    summary = sealed(pin(FORMAL), FORMAL)
    assert summary["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and summary["repeat_added"] == 0
    events = [json.loads(line) for line in formal["raw"][original.H.L.EVENTS].splitlines()]
    progress = json.loads(formal["raw"][original.H.L.PROGRESS])
    assert [event["slots"] for event in summary["events"]] == [[key] for key in SCOPES[::-1]]
    assert all(events.count(event) == 1 for event in summary["events"])
    for axis, fields in summary["counts"].items():
        assert fields == [progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]]
    daily_ref, month_ref = [pin(ACCEPTED / f"{name}_CANDIDATE.json") for name in ("DAILY", "MONTH")]
    daily, month = sealed(daily_ref), sealed(month_ref)
    assert (daily["task_id"], month["scope"]) == SCOPES
    assert daily_ref == summary["events"][1]["evidence"]
    assert summary["events"][0]["evidence"]["acceptance"] == month["acceptance"]
    assert summary["events"][0]["evidence"]["formal_keys"] == month["formal_keys"] == 27267
    assert daily["keys"] == 62598 and daily["samples"] == 72 and month["independent_samples"] == 1464
    pair_path = Path(summary["pair"]["path"])
    pair = sealed(summary["pair"], pair_path)
    assert daily["pair"] == summary["pair"]
    release = sealed(daily["lock_release"], ACCEPTED / "SAME_INODE_RELEASE.json")
    wait = sealed(release["parent_actual_wait"], pair_path.with_name("WAIT.json"))
    identity = original.R.LOCK.stat()
    assert pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"]
    assert pair["drain"]["all_other_openers_gone"] and set(pair["waits"]) == {"daily", "month"}
    assert wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
    assert release["pair_result"] == wait["controller_result"] == summary["pair"]
    assert release["acquired"] is release["closed"] is True
    assert (release["device"], release["inode"]) == (identity.st_dev, identity.st_ino)
    for record in pair["waits"].values():
        assert record["source"] == "OWN_SUBPROCESS_WAIT" and record["native_exit"] == 0
    for candidate in (daily, month):
        for phase, native in candidate["native"].items():
            terminal = sealed(native["exit"])
            assert terminal["phase"] == phase and terminal["native_exit"] == terminal["supervisor_exit"] == 0
    return summary, daily, month


def load_original():
    source = PREVIOUS / "preflight.py"
    assert sha256(source.read_bytes()).hexdigest() == ORIGINAL_SHA
    spec = importlib.util.spec_from_file_location("_daily_monthly_wave30_preflight", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.HERE = HERE
    module.PAIR_POST = FORMAL
    module.verify_pair = verify_previous
    return module


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    original = load_original()
    action, = sys.argv[1:]
    {"scan": original.queue_scan, "daily": original.daily_preflight, "monthly": original.monthly_preflight}[action]()
