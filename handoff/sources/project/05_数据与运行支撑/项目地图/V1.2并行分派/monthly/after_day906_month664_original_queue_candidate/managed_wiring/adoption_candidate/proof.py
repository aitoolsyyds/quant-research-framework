"""Verify only the exact day04/month43 terminal, then reuse original physical review."""
from reuse import HERE as OWNER, bind
from recovery_custody import historical_fiscal

bind(globals(), "proof.py", (
    ('F.LANES / "monthly/after_day905_month663_original_queue_readback/HANDOFF.json"',
     'NATIVE_HOME.parent / "HANDOFF.json"', 1),
    ('6ea253f3f642fd7815a3e69e82ee8735a616de451ac64e2da523fd82ef70faea',
     'd1292d2d76c7cd78ee7ad88fefee7de925dc735c4afb70a1797479e78282f8f1', 1),
    ('''    live = F.custody(historical=True)
    need(live["shared_lock"]==lock and live["fiscal"]["final"]==formal,"EXACT_FISCAL132_AND_CROSS032_040_HISTORICAL_CHAIN")
    sealed = F.fiscal_gate(lock,formal,sealed=True)
    need(F.handoff(live)==sealed,"EXACT_DAY03_MONTH36_SEALED_FORMAL_CUSTODY_CHANGED")
    return sealed''', '''    return historical_fiscal(lock, formal)''', 1),
    ('    job = open_job(name)', '''    from native_sequence import JOB_NAME, verify_release
    need(name == JOB_NAME, "ONLY_EXACT_DAY04_MONTH43_NATIVE_JOB")
    verify_release("6ac62fe023617ef7c03c9186f93da631cd30e1389214fe1671ef563d524880be")
    job = open_job(name)''', 1),
    ('    result = read_pin(receipt)\n    current =', '    result = read_pin(receipt)\n    exact_terminal(result)\n    current =', 1),
    ('WAITING_FOR_ACTUAL_DAY03_MONTH36_PARENT_WAIT', 'WAITING_FOR_ACTUAL_DAY04_MONTH43_PARENT_WAIT', 1),
    ('ACTUAL_PAIR_DAY03_MONTH36_RELEASED', 'ACTUAL_PAIR_DAY04_MONTH43_RELEASED', 1),
    ('fiscal132', 'fiscal134', 2),
    ('EXACT_PREVIOUS_ACTUAL_PAIR_AND_905_663_BOOK_BASELINE_REQUIRED', 'EXACT_PREVIOUS_ACTUAL_PAIR_AND_906_664_BOOK_BASELINE_REQUIRED', 1),
    ('DAILY_BUCKET_03_NATIVE_MEMBERSHIP_REQUIRED', 'DAILY_BUCKET_04_NATIVE_MEMBERSHIP_REQUIRED', 1),
    ('staged["pair"] == PAIR', '[staged["daily"]["scope"], staged["monthly"]["scope"]] == PAIR', 1),
    ('staged["actual_preflights"]["monthly"]', 'staged["monthly"]["native_receipt"]', 1),
    ('sealed["actual_preflights"]["daily"]', 'sealed["daily"]["native_receipt"]', 1),
    ('sealed["actual_preflights"]["monthly"]', 'sealed["monthly"]["native_receipt"]', 1),
    ('MONTH33_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT', 'MONTH43_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT', 1),
))


def exact_terminal(result):
    need(set(result) == {"status", "pair", "actual_parent_wait", "original_result", "original_A_B_phases",
                         "same_inode_release", "formal_write"}
         and result["status"] == "ACTUAL_PAIR_DAY04_MONTH43_RELEASED" and result["pair"] == PAIR
         and result["formal_write"] is False, "EXACT_DAY04_MONTH43_ORIGINAL_TERMINAL_SCHEMA_REQUIRED")
