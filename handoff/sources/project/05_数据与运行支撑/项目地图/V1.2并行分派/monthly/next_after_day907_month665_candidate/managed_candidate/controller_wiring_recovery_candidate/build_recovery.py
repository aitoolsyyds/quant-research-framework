"""Bind the failed-attempt recovery to the sealed joint source, with a fresh BOARD owner."""
import ast
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("controller_wiring")
PRIOR_RELEASE = "8b9696bd42be3d042a06e30e3bf44a5a9a9e11776d1c7228329c5154f87cffe9"


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def replace(text, before, after):
    if text.count(before) != 1:
        raise ValueError("RECOVERY_ORIGINAL_EDIT_SITE_CHANGED:" + before)
    return text.replace(before, after, 1)


def updated(name, source):
    if name == "contract.py":
        source = replace(source, "DAY_OWNER = BRANCHES / DAY",
                         'DAY_OWNER = ROOT / "因子研究与量化选股/V1.2全量验收/daily6_after_cross064_05_2024_retry002"')
        source = replace(source, '"build_sources.py"', '"build_recovery.py"')
        source = replace(source, '"scope_preview.py")', '"scope_preview.py", "recovery_gate.py")')
    if name == "controller.py":
        source = replace(source, 'name == "day05-month29-after-cross064-072"',
                         'name == "day05-month29-after-cross064-072-retry002"')
        source = replace(source, "RUN_DAILY05_2024_AND_MONTH29_2019_AFTER_FISCAL136_AND_CROSS064_072",
                         "RETRY002_DAILY05_2024_AND_MONTH29_2019_AFTER_FAILED_SAME_INODE_RELEASE")
    if name == "release.py":
        source = replace(source, 'job.parent == HERE / "controller_runs" and job.resolve() == job',
                         'job.name == "day05-month29-after-cross064-072-retry002"\n'
                         '         and job.parent == HERE / "controller_runs" and job.resolve() == job')
    if name == "fiscal_gate.py":
        source = replace(source, '    cross = cross_latest(upstream, lock)\n',
            '    cross = cross_latest(upstream, lock)\n'
            '    from recovery_gate import failed_release\n'
            '    failure = failed_release(refs, lock, cross, historical=historical)\n')
        source = replace(source, '"last_predecessor_released_at": cross["closed_at"], "pid": upstream["pid"]}',
            '"last_predecessor_released_at": failure["released_at"], "pid": upstream["pid"], "failed_attempt": failure}')
        source = replace(source, '"last_predecessor_released_at": live["last_predecessor_released_at"]}',
            '"last_predecessor_released_at": live["last_predecessor_released_at"], "failed_attempt": live["failed_attempt"]}')
        source = replace(source, '"proof": live["proof"], "release": live["cross_if_preceded"]["release"]',
            '"proof": live["proof"], "release": live["failed_attempt"]["receipt"]')
    if name == "preflight_candidate.py":
        source = replace(source, '"fiscal": actual["fiscal"]["final"], "cross": actual["cross_if_preceded"],',
            '"fiscal": actual["fiscal"]["final"], "cross": actual["cross_if_preceded"],\n'
            '                      "failed_attempt": actual["failed_attempt"],')
        source = replace(source, '"stage": stage, "cross": actual["cross_if_preceded"]}',
            '"stage": stage, "cross": actual["cross_if_preceded"], "failed_attempt": actual["failed_attempt"]}')
    if name == "formal_adoption_preview.py":
        source = replace(source, 'controller_runs/day05-month29-after-cross064-072"',
                         'controller_runs/day05-month29-after-cross064-072-retry002"')
    return source


if __name__ == "__main__":
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("ISOLATED_RECOVERY_SOURCE_BUILD_REQUIRED")
    release_path = PRIOR / "WIRING_RELEASE.json"
    if pin(release_path)["sha256"] != PRIOR_RELEASE:
        raise ValueError("PRIOR_JOINT_SOURCE_RELEASE_DRIFT")
    release = json.loads(release_path.read_bytes())
    for name in ("contract.py", "controller.py", "fiscal_gate.py", "preflight_candidate.py", "prepare_pair.py",
                 "scope_preview.py", "live_queue.py", "native.py", "month_adapter.py", "release.py",
                 "formal_adoption_preview.py"):
        old = PRIOR / name
        if pin(old) != release["files"][name]:
            raise ValueError("PRIOR_JOINT_SOURCE_DIGEST_DRIFT:" + name)
        text = updated(name, old.read_text())
        ast.parse(text, filename=name)
        new = HERE / name
        if new.exists() and new.read_text() != text:
            raise ValueError("PRESERVE_DIFFERENT_RECOVERY_SOURCE:" + name)
        if not new.exists():
            with new.open("x") as stream:
                stream.write(text)
