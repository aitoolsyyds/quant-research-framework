"""Use the previous original journal test with actual current books in private copies."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import DONOR, pinned
from recovery_custody import known_recovery

KNOWN_SHA = "8415af8c8abf72eb44d972409bf8b90d01539489efc066990ba01cb5f4504817"
source = pinned(DONOR / "verify_journal_private.py", KNOWN_SHA)
updates = (
    ('source["actual_preflights"]["monthly"]', 'source["monthly"]["native_receipt"]'),
    ('MONTH33_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT', 'MONTH43_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT'),
    ('    old_queue = read_pin(source["queue"])', '''    strict_terminal = {
        "status": "ACTUAL_PAIR_DAY04_MONTH43_RELEASED", "pair": [DAY, MONTH], "formal_write": False,
        "actual_parent_wait": {}, "original_result": {}, "original_A_B_phases": {}, "same_inode_release": {},
    }
    P.exact_terminal(strict_terminal)
    rejected(lambda: P.exact_terminal(strict_terminal | {"duplicate_source": True}), "EXACT_DAY04_MONTH43_ORIGINAL_TERMINAL_SCHEMA")
    rejected(lambda: P.exact_terminal(strict_terminal | {"pair": ["other39-daily6.03.2024", "month61.36.2018"]}),
             "EXACT_DAY04_MONTH43_ORIGINAL_TERMINAL_SCHEMA")
    fake_grant = {"fixture": True, "pair": [DAY, MONTH]}
    ref = save(case / "private-original-grant.json", fake_grant | {"unapproved_extra_field": True})
    with patch.object(A, "HERE", case):
        rejected(lambda: A.check_grant(ref, fake_grant), "COORDINATOR_GRANT_DOES_NOT_MATCH_REAL_PAIR_EVIDENCE")
    old_queue = read_pin(source["queue"])'''),
    ('        with L.writer(work):\n            if key=="foreign":', '''        assert known_recovery(ctl, work, info["evidence"]["formal_three_books_before"]) is True
        original_header = (work/"active.json").read_bytes()
        save(work/"active.json", journal | {"tasks": ["month61.36.2018", "other39-daily6.03.2024"]})
        assert known_recovery(ctl, work, info["evidence"]["formal_three_books_before"]) is False
        (work/"active.json").write_bytes(original_header)
        with L.writer(work):
            if key=="foreign":'''),
    ('                changed=month.shared.snapshot(ctl)\n', '''                changed=month.shared.snapshot(ctl)
                rejected(lambda:known_recovery(ctl,work,info["evidence"]["formal_three_books_before"]),
                         "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
'''),
    ('"conflict_preserved":True', '"conflict_preserved":True,"third_hash_rejected_by_readonly_custody_and_original_writer":True'),
    ('"exactly_two_contiguous_events":True,"other_axes_and_fiscal_index_unchanged":True',
     '"exactly_two_contiguous_events":True,"other_axes_and_fiscal_index_unchanged":True,'
     '"owned_partial_journal_passed_readonly_custody":True,"foreign_pair_recovery_wait_required":True'),
    ('''    assert actual["closed"] is True and previous["scope"]==["other39-daily6.02.2024","month61.33.2018"]
    with patch.object(P.F,"custody",return_value={"shared_lock":lock,"fiscal":{"final":{"fixture":"real Wave28"}}}):
        rejected(lambda:P.actual_historical_fiscal(lock,{"fixture":"wrong fiscal"}),"EXACT_FISCAL132_AND_CROSS032_040_HISTORICAL_CHAIN")
    return {"wrong_fiscal_identity_refused":True,"previous_actual_release_preserved":True}''',
     '''    assert actual["closed"] is True and previous["scope"]==["other39-daily6.03.2024","month61.36.2018"]
    rejected(lambda:P.actual("day03-month36-after-cross032-040"),"ONLY_EXACT_DAY04_MONTH43_NATIVE_JOB")
    return {"previous_actual_pair_refused":True,"previous_actual_release_preserved":True,
            "extra_terminal_and_grant_fields_refused":True}'''),
    ('DAY03_MONTH36_PRIVATE_JOURNAL_ACTUAL_KILL_AND_RECOVER', 'DAY04_MONTH43_PRIVATE_JOURNAL_ACTUAL_KILL_AND_RECOVER'),
)
for before, after in updates:
    if source.count(before) != 1:
        raise ValueError("PRIVATE_TEST_BINDING_CHANGED:" + before)
    source = source.replace(before, after)
exec(compile(source, str(DONOR / "verify_journal_private.py"), "exec"), globals())
