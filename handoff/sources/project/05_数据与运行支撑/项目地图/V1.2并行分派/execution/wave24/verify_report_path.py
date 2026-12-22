"""Check root inference against one already accepted, read-only 03 report input."""
from difflib import unified_diff
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
LANE = Path("05_数据与运行支撑/项目地图/V1.2并行分派")
RELATIVE = LANE / "execution/wave24/report_spy_pair.py"
PROJECT = next(path for path in HERE.parents if (path / RELATIVE).is_file())
OLD = HERE.parent / "wave23"
ACCEPTED = PROJECT / LANE / "assets/wave14/moderator_canonical_1539"
DB = PROJECT / LANE / "research/wave4/moderator_wave14_canonical_1539/round_trip.sqlite3"
REPORT = ACCEPTED / "actual_04_report.json"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def ref(path):
    return {"path": str(path), "sha256": digest(path)}


def main(out):
    out.mkdir()
    dependencies = [
        OLD / "report_spy_pair.py", OLD / "RESULT.json", DB, REPORT, ACCEPTED / "CANONICAL_READBACK.json",
        *(PROJECT / LANE / "research/wave4" / f for f in ("option_replay.py", "spy_close_evidence.py", "build_inputs.py")),
        PROJECT / LANE / "research/wave4/moderator_recheck/evidence.json",
        PROJECT / LANE / "assets/wave14/CBOE_SPY_TWO_SNAPSHOT_INPUT.json", PROJECT / LANE / "portal/performance.py",
    ]
    sealed = [ref(path) for path in dependencies]
    registered = json.loads((ACCEPTED / "CANONICAL_READBACK.json").read_bytes())
    assert any(row["path"] == str(DB) and row["sha256"] == digest(DB) for row in registered["program_and_evidence"])
    assert registered["options_report"]["sha256"] == digest(REPORT)
    reference = REPORT.read_bytes()
    commands = []

    def run(label, argv, cwd, expected=0, error=None, report=True):
        process = subprocess.run(argv, cwd=cwd, capture_output=True, timeout=20)
        stdout, stderr = out / (label + ".stdout"), out / (label + ".stderr")
        stdout.write_bytes(process.stdout)
        stderr.write_bytes(process.stderr)
        commands.append({"label": label, "argv": list(map(str, argv)), "cwd": str(cwd), "exit": process.returncode,
                         "stdout": ref(stdout), "stderr": ref(stderr)})
        assert process.returncode == expected, (label, process.stderr)
        if expected == 0 and report:
            assert process.stdout == reference and process.stderr == b"", label
        if error:
            assert error in process.stderr, (label, process.stderr)

    old = OLD / "report_spy_pair.py"
    fixed = HERE / RELATIVE.name

    def cli(script, database=DB, *options):
        return [sys.executable, "-B", script, "--db", database, *options]

    run("old_default_fails", cli(old), PROJECT, expected=1, error=b"No module named 'option_replay'")
    run("old_explicit_matches_approved_report", cli(old, DB, "--source-tree", PROJECT), PROJECT)
    run("new_default_project_cwd", cli(fixed), PROJECT)
    run("new_explicit_project_cwd", cli(fixed, DB, "--source-tree", PROJECT), PROJECT)
    run("new_default_outside_project", cli(fixed), Path("/"))
    spaced = out / "different cwd with spaces"
    spaced.mkdir()
    local_db = os.path.relpath(DB, spaced)
    run("new_default_relative_db", cli(fixed, local_db), spaced)
    run("new_explicit_relative_tree_and_db", cli(fixed, local_db, "--source-tree", os.path.relpath(PROJECT, spaced)), spaced)
    alias = spaced / "report command.py"
    alias.symlink_to(fixed)
    run("new_default_through_script_symlink", cli(alias), Path("/"))
    run("new_rejects_invalid_explicit_tree", cli(fixed, DB, "--source-tree", spaced), PROJECT,
        expected=2, error=b"Project source tree with option_replay.py and performance.py not found")

    staged = out / "staged" / RELATIVE
    staged.parent.mkdir(parents=True)
    shutil.copyfile(old, staged)
    run("patch_applies_to_new_wave_staging_copy",
        ["patch", "-p1", "-f", "-i", HERE / "report_spy_pair_path_fix.patch"], out / "staged", report=False)
    assert digest(staged) == digest(fixed)
    run("staged_entry_finds_project_from_other_depth", cli(staged), Path("/"))

    assert all(ref(Path(row["path"])) == row for row in sealed)
    report = json.loads(reference)["report"]
    (out / "verification.json").write_text(json.dumps({
        "status": "PASS", "commands": commands, "inputs": sealed, "fixed_db": ref(DB), "approved_report": ref(REPORT),
        "checked_report_fields": {key: report[key] for key in
                                  ("report_id", "source_ledger_id", "closing_nav", "net_return_pct", "fees")},
    }, ensure_ascii=False, indent=2) + "\n")
    print(f"PASS {len(commands)} subprocesses; exact accepted report {report['report_id']}")


if __name__ == "__main__":
    if sys.argv[1] == "--build-patch":
        original = (OLD / RELATIVE.name).read_text().splitlines(keepends=True)
        candidate = (HERE / RELATIVE.name).read_text().splitlines(keepends=True)
        (HERE / "report_spy_pair_path_fix.patch").write_text(
            "".join(unified_diff(original, candidate, f"a/{RELATIVE}", f"b/{RELATIVE}")))
    else:
        output = (HERE / sys.argv[1]).resolve()
        assert output.parent == HERE
        main(output)
