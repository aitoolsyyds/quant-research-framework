"""Derive four operating entry points from the successfully used Retry002 sources."""
from hashlib import sha256
import ast
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
OLD = HERE.parents[1] / "next_after_day907_month665_candidate/managed_candidate/controller_wiring_recovery_candidate"
RELEASE = OLD / "RECOVERY_RELEASE.json"
EXPECTED_RELEASE = "982c777cdd37590bb4bc0d8dcd4b70856ffcc835d063a576283d352519271e8b"
JOB = "day06-month31-after-cross080-088"
EDITS = {
    "controller.py": (
        ("day05-month29-after-cross064-072-retry002", JOB, 1),
        ("RETRY002_DAILY05_2024_AND_MONTH29_2019_AFTER_FAILED_SAME_INODE_RELEASE",
         "RUN_DAILY06_2024_AND_MONTH31_2019_AFTER_FISCAL138_AND_CROSS080_088", 1),
        ("wave30_handoff", "wave31_handoff", 1),
        ('read_pin(sources["queue"])["fiscal136"]', 'queue["fiscal138"]', 1),
        ('    previous = read_pin(sources["previous_controller"])\n    old_contract = read_pin(previous["files"]["contract"])\n    source = checked(old_contract["original_parent_source"])',
         '    source = checked(sources["original_parent_source"])', 1),

    ),
    "native.py": (("FROZEN, DAY, 59868, 72", "FROZEN, DAY, 57936, 72", 1), ("YEAR=2019, BUCKET=29", "YEAR=2019, BUCKET=31", 1)),
    "month_adapter.py": (),
    "release.py": (
        ("day05-month29-after-cross064-072-retry002", JOB, 1),
        ("59868, 72", "57936, 72", 1),
        ("26169, 1464", "27206, 1464", 1),
        ("ACTUAL_PAIR_DAY05_MONTH29_RELEASED", "ACTUAL_PAIR_DAY06_MONTH31_RELEASED", 1),
        ("wave30_handoff", "wave31_handoff", 2),
    ),
}


def digest(data):
    return sha256(data).hexdigest()


if __name__ == "__main__":
    body = RELEASE.read_bytes()
    if digest(body) != EXPECTED_RELEASE:
        raise ValueError("EXACT_SUCCESSFUL_RETRY002_RELEASE_REQUIRED")
    old_pins = json.loads(body)["files"]
    for name, changes in EDITS.items():
        src = OLD / name
        raw = src.read_bytes()
        if digest(raw) != old_pins[name]["sha256"]:
            raise ValueError("EXACT_ORIGINAL_FILE_REQUIRED:" + name)
        text = raw.decode()
        for before, after, count in changes:
            if text.count(before) != count:
                raise ValueError("EXACT_ORIGINAL_CHANGE_SITE_REQUIRED:" + name + ":" + before)
            text = text.replace(before, after)
        ast.parse(text, filename=name)
        output = HERE / name
        if output.exists():
            if output.read_text() != text:
                raise ValueError("PRESERVE_DIFFERENT_CANDIDATE_FILE:" + name)
        else:
            with output.open("x") as stream:
                stream.write(text)
