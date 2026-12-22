"""Run the original unified reporter and remaining-scope reader with private outputs."""
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
from tempfile import mkdtemp

HERE = Path(__file__).resolve().parent
ROOT = next(p for p in HERE.parents if p.name == "量化研究")
FACTOR = ROOT / "因子研究与量化选股"
CANON = FACTOR / "技术265进度统计"
SOURCE = CANON / "统计技术265进度.py"
TODO = FACTOR / "02量化研究_全量ToDo清单.md"
SEALED_OLD = CANON / "技术265进度_当前.json"
REMAIN = FACTOR / "V1.2全量验收/read_remaining_scopes.py"


def pin(p):
    return sha256(p.read_bytes()).hexdigest()


def replace(raw, a, b):
    if raw.count(a) != 1:
        raise ValueError("EXACT_PRIVATE_REPORT_SITE_REQUIRED:" + a)
    return raw.replace(a, b)


def load(path):
    return json.loads(path.read_bytes())


def pair(row):
    return row["native"], row["year"]


def guarded(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
        raise PermissionError("REPORT_ONLY_NO_LOCK_OR_NETWORK")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.suffix.lower() in {".npz", ".npy", ".parquet", ".lock", ".arrow", ".gz", ".zip", ".csv"}:
            raise PermissionError("REPORT_ONLY_NO_DATA_BODY_OR_LOCK")
        if args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND) and not path.is_relative_to(HERE):
            raise PermissionError("REPORT_ONLY_PRIVATE_WRITES:" + str(path))


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    watched = (SOURCE, TODO, SEALED_OLD, REMAIN)
    before = {p: pin(p) for p in watched}
    sys.addaudithook(guarded)
    sys.path.insert(0, str(HERE))
    sys.path.insert(0, str(CANON))
    from cold_195372 import apply_195372

    home = Path(mkdtemp(prefix="report-verification-", dir=HERE))
    clone_todo = home / TODO.name
    shutil.copyfile(TODO, clone_todo)
    raw = replace(SOURCE.read_text(), "REPORT = Path(__file__).resolve().parent", "REPORT = PRIVATE_REPORT")
    raw = replace(raw, "todo = BASE / '02量化研究_全量ToDo清单.md'", "todo = PRIVATE_TODO")
    raw = replace(raw, "    computed, accepted, structure_only, partial = [], [], [], []",
                  "    recovery_195372, unresolved = apply_recovery(selected, unresolved)\n"
                  "    computed, accepted, structure_only, partial = [], [], [], []")
    raw = replace(raw, "        paired_cold_recovery=paired_recovery,", "        paired_cold_recovery=paired_recovery,\n"
                  "        cold_recovery_195372=recovery_195372,")

    def apply_twice(selected, unresolved):
        note, status = apply_195372(selected, unresolved, HERE.parent / "attempt-001")
        row = next(r for r in selected[(195372, "2012")] if r.get("check_proof",{}).get("original_retained_prefix"))
        before_again = dict(row)
        again, status_again = apply_195372(selected, status, HERE.parent / "attempt-001")
        assert before_again == row and status_again == status
        assert again.keys() == note.keys()
        return note, status

    scope = {"__file__":str(SOURCE),"__name__":"_private_report_195372",
             "PRIVATE_REPORT":home,"PRIVATE_TODO":clone_todo,"apply_recovery":apply_twice}
    exec(compile(raw, str(SOURCE), "exec"), scope)
    new = scope["run"]()
    old = load(SEALED_OLD)
    one = (195372, "2012")
    assert [pair(row) for row in new["computed_rows"] if pair(row)==one] == [one]
    assert [pair(row) for row in new["zero_sample_rows"] if pair(row)==one] == [one]
    for key in ("computed_rows", "zero_sample_rows"):
        assert {pair(row) for row in new[key]} - {one} == {pair(row) for row in old[key]} - {one}, key
    assert old["accepted_rows"] == new["accepted_rows"] and old["numeric_sample_total"] == new["numeric_sample_total"] == 360
    assert new["denominator"] == old["denominator"] and new["formal_credit"] == old["formal_credit"] == 0
    for key in ("calculation_complete","structure_and_contract_check_passed","structure_only_zero_numeric_samples"):
        assert (new[key]["keys"] - old[key]["keys"], new[key]["security_years"] - old[key]["security_years"]) == (79000,1), key
    assert new["partial_full316_committed_keys_lower_bound"] == old["partial_full316_committed_keys_lower_bound"] - 76472
    assert new["partial_security_years"] == old["partial_security_years"] - 1
    assert new["unresolved"] == [r for r in old["unresolved"] if r not in new["cold_recovery_195372"]["resolved_inventory_lookups"]]

    sys.path.insert(0, str(REMAIN.parent))
    rest = replace(REMAIN.read_text(), "tech = doc(review.TECH)", "tech = doc(PRIVATE_TECH)")
    env = {"__file__":str(REMAIN),"__name__":"_private_remaining_195372","PRIVATE_TECH":home / SEALED_OLD.name}
    exec(compile(rest, str(REMAIN), "exec"), env)
    remaining = env["read_remaining"]()
    stage = remaining["technical265"]
    assert stage["frozen_numeric_sample_count"] == 360
    assert [195372,79000] in stage["by_year"]["2012"]["STRUCTURE_ONLY_ZERO_NUMERIC_SAMPLES"]
    assert all(pair(r) != one for r in stage["partial_reuse_candidates"])
    (home / "REMAINING_SCOPE.json").write_text(json.dumps(remaining,ensure_ascii=False,indent=2)+"\n")
    assert {p:pin(p) for p in watched} == before
    result = {"status":"PASS_ACTUAL_195372_PRIVATE_REPORT_AND_REMAINING_SCOPE","verify_home":str(home),
              "real_record":new["cold_recovery_195372"],"from":{k:old[k] for k in ("at","calculation_complete",
                  "structure_and_contract_check_passed","numeric_sample_total","partial_full316_committed_keys_lower_bound")},
              "to":{k:new[k] for k in ("at","calculation_complete","structure_and_contract_check_passed",
                                       "numeric_sample_total","partial_full316_committed_keys_lower_bound")},
              "remaining_units_by_status":stage["units_by_status"],"remaining_keys_by_status":stage["keys_by_status"],
              "shared_inputs_and_reports_unchanged":True,"formal_credit_delta":0}
    (home / "RESULT.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps(result,ensure_ascii=False))


if __name__ == "__main__":
    main()
