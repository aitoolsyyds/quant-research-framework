"""Exercise exact A/B control preparation and in-memory order checks without production."""
import ast
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import inspect
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import CodeType

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed_v2 as m


def verify(path):
    frozen = m.static_stage()
    path.write_text(json.dumps(frozen, ensure_ascii=False))
    m.STAGING = path
    rt = m.runtime()
    p = m.pinned_module("_wave35_original_namespace_audit", m.W31 / "verify_rebound_controls.py",
                        "4e9d769bcdb40a64cce62583f9a2330d2069f23305195629dcab65ba66d00a7f")
    supervisor = rt["load"]("_wave18_original_phase_supervisor", rt["SUPERVISOR"], rt["PINNED_CODE"][rt["SUPERVISOR"]])
    checker = rt["check"].__globals__["frozen"].check_fiscal
    producer = rt["R"].frozen.ORIGINAL
    scopes = {"wrapper": vars(m), "native": rt, "phase": vars(supervisor), "native_readback": vars(rt["ENGINE"]),
              "A_B_preparation": {"comparator": checker.comparator, "compare_month": checker.compare_month,
                                  "fiscal_run": producer.fiscal_run}}
    audit = {name: p.audit_functions(m.P.ROOT, space) for name, space in scopes.items()}
    missing = {name: row["missing_globals"] for name, row in audit.items() if row["missing_globals"]}
    m.need(not missing and m.Counter is m.verify_month_buckets.__globals__["Counter"],
           "UNBOUND_ORIGINAL_GLOBAL:" + str(missing))
    argv_functions = (m.saved_parent, rt["dispatch"], rt["terminal_readback"], supervisor.launch, rt["ENGINE"].read_proof)
    m.need(all(all(flag in function.__code__.co_consts for flag in ("-I", "-B", "-u"))
               for function in argv_functions), "ORIGINAL_PARENT_CHILD_READBACK_ARGV_DRIFT")
    donor = m.bound(m.sealed(m.DONOR_STAGE, m.DONOR_STAGE_SHA))
    fiscal_readback = donor["predecessors"]["fiscal142"]
    private_books = {"test_marker": "current formal post only"}
    empty = {"private_test_only": True}
    custody = m.stage_custody({"fiscal144": fiscal_readback, "cross128": empty, "locator": empty, "same_inode": empty,
        "joint": {key: empty for key in ("formal", "actual_native", "actual_native_wait", "post_wait",
                                        "actual_same_inode_release", "formal_at")} | {"formal_books": private_books}})
    m.need("books" not in custody["fiscal144"] and custody["current_bookkeeping"]["books"] == private_books,
           "NATIVE_RETAINED_REFS_WOULD_REOPEN_HISTORICAL_MUTABLE_BOOKS")
    code_refs = m.code_pins(m.original_owner())
    m.retained_refs(code_refs)
    qualification = frozen["metadata_inputs"]["axis"]
    allowed = Path(qualification["path"])
    old_annual = {Path(row["ready"]["path"]) for row in donor["expected"].values()}
    m.need(len(old_annual) == 1 and next(iter(old_annual)).name == "expected_2021.json",
           "PRIVATE_EXPECTS_ORIGINAL_2021_CONTROL_AS_NEGATIVE")
    source_contract = m.source_contract
    control, control_ref = source_contract()
    stale = deepcopy(control)
    stale["verified_original_inputs"]["B_annual_2022"] = next(iter(donor["expected"].values()))["ready"]
    m.source_contract = lambda: (stale, control_ref)
    try:
        m.static_stage()
    except ValueError as rejected:
        m.need(str(rejected) == "WAVE35_EXACT_2022_ANNUAL_OWNER_REQUIRED", "WRONG_STALE_2021_REJECTION")
    else:
        raise ValueError("STALE_2021_ANNUAL_ACCEPTED_FOR_2022")
    finally:
        m.source_contract = source_contract
    child = ast.parse(inspect.getsource(rt["child"])).body[0]
    phase = next(node for node in child.body if isinstance(node, ast.If)
                 and ast.unparse(node.test) == "phase == 'compute'")
    phases = ([ast.unparse(node) for node in phase.body], [ast.unparse(node) for node in phase.orelse])
    m.need(phases == (["policy_ref, policy, _, _ = frozen_controls()",
                       "R.frozen.ORIGINAL.fiscal_run(policy_ref, policy, SCOPE, OUT)"], ["check(saved)"])
           and "checker.compare_month" in inspect.getsource(rt["check"]),
           "ORIGINAL_STRICT_A_PRODUCE_AND_B_COMPARE_PHASE_ROUTING_REQUIRED")
    forbidden = old_annual | {Path(row["path"]) for row in frozen["prepared_manifest"]} | {
        Path(row["expected_rows"]["path"]) for row in frozen["expected"].values()}
    opens = []
    annual_opens = []
    expected_annual = Path(next(iter(frozen["expected"].values()))["ready"]["path"])
    active = True

    def fence(event, args):
        if not active:
            return
        m.need(not event.startswith(("socket.", "fcntl.", "subprocess."))
               and event not in {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink"}, "PRIVATE_NO_MUTATION_LOCK_NETWORK")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        m.need(path not in forbidden and not args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
               and (path == allowed or path.suffix not in {".lock", ".gz", ".npz", ".parquet", ".zst"}),
               "PRIVATE_REFUSES_FINANCIAL_BODY_LOCK_WRITE:" + str(path))
        if path == allowed:
            opens.append(str(path))
        if path == expected_annual:
            annual_opens.append(str(path))

    sys.addaudithook(fence)
    try:
        m.need(m.P.pin(allowed) == qualification, "ORIGINAL_EXACT_AXIS")
        policy_ref, policy, _, plan = rt["frozen_controls"]()
        calc = plan["calculation_plan"]
        m.need(policy_ref == frozen["policy"] and calc["prepared"] == frozen["prepared_manifest"]
               and calc["month_keys"] == m.KEYS and calc["independent_answer_body_reads"] == 0
               and plan["independent_ready"] == {month: value["ready"] for month, value in frozen["expected"].items()},
               "ORIGINAL_A_B_CONTROL_REHEARSAL_DRIFT")
        m.need(expected_annual.name == "expected_2022.json" and annual_opens
               and all(row["year"] == 2022 for row in frozen["expected"].values()),
               "REAL_FROZEN_2022_ANNUAL_READ_REQUIRED")
        for month, value in calc["months"].items():
            row = frozen["calendar"][month]
            m.need((value["decision_at"], value["total_keys"], value["key_sha256"])
                   == (row["decision_at"], row["keys"], row["full_key_sha256"]), "ORIGINAL_CALENDAR_DRIFT:" + month)
        code, reader, schema, wire = checker.comparator(policy)
        m.need(isinstance(code, CodeType) and reader.__name__ == "Partition" and bool(schema) and len(wire) == 162,
               "ORIGINAL_INDEPENDENT_COMPARATOR_NOT_READY")
        m.need(m.P.pin(Path(producer.__file__)) == frozen["producer"]
               and m.P.pin(Path(checker.__file__)) == frozen["independent_adapter"], "WRONG_ORIGINAL_A_B_ENTRY")
        # Order validation is exercised in memory only. Timestamp and marker are private cases.
        t = datetime(2020, 1, 1, tzinfo=timezone.utc)
        fake_book = {"isolated_test_only": True}
        saved = {"predecessors": {"cross_release_at": t.isoformat(), "isolated_test_only": True},
                 "shared_lock": fake_book, "baseline": {"fiscal_transaction_files": fake_book, "task_identity": m.OWNER}}
        ref = {"isolated_test_only": True}
        binding = rt["order_binding"](saved, ref)
        valid = binding | {"issuer_chat": rt["predecessor"].ISSUER, "status": "RELEASED_FOR_THIS_SCOPE",
                           "start_at": t.isoformat(), "end_at": (t + timedelta(minutes=9)).isoformat()}
        rt["check_order"](valid, saved, ref, now=(t + timedelta(minutes=1)).isoformat())
        refusals = {}
        for name, changed in {
            "old_scope": {"scope": m.PREVIOUS},
            "old_chain": {"queue_order": m.CHAIN[:-1]},
            "wrong_book": {"formal_files": {}},
            "wrong_stage": {"staging": {}},
            "early_start": {"start_at": (t - timedelta(seconds=1)).isoformat()},
            "long_window": {"end_at": (t + timedelta(minutes=11)).isoformat()},
        }.items():
            try:
                rt["check_order"](valid | changed, saved, ref, now=(t + timedelta(minutes=1)).isoformat())
            except ValueError as error:
                refusals[name] = str(error)
            else:
                raise ValueError("PRIVATE_ORDER_CASE_SHOULD_REFUSE:" + name)
    finally:
        active = False
    return {"status": "PASS_PRIVATE_ORIGINAL_A_B_BOUND_AND_ORDER_GUARDS", "frozen_controls": m.EXPECTED,
            "prepared_manifest": len(calc["prepared"]), "fixed_samples": m.SAMPLES, "prepared_body_reads": 0,
            "qualification_metadata_opens": len(opens),
            "year_2022_annual_metadata_opens": len(annual_opens), "year_2021_annual_metadata_opens": 0,
            "year_2021_as_2022_refused": True, "original_role_routing_audit": {"A": phases[0], "B": phases[1]}, "audited_functions": {name: row["functions_checked"] for name, row in audit.items()},
            "unbound_globals": missing, "verified_runtime_code_pins": len(code_refs),
            "historical_mutable_books_excluded_from_native_custody": True,
            "private_order_cases": refusals, "live_order_issued": False,
            "production_lock_opened": False, "production_started": False}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    assert not m.HOME.exists()
    with TemporaryDirectory(dir=HERE, prefix="private-controls-") as temporary:
        report = verify(Path(temporary) / "FROZEN_FIXTURE.json")
    assert not m.HOME.exists()
    print(json.dumps(report, ensure_ascii=False, indent=2))
