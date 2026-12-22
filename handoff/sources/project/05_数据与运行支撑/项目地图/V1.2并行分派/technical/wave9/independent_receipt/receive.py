"""Verify frozen Wave 9 outputs after the original owner has released the shared lock."""
from collections import Counter
from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
import json
import math
import os
from pathlib import Path
from struct import pack, unpack
import sys

from pyarrow.parquet import ParquetFile

from wait_terminal import JOURNAL, PID, OUT, acquisition, journal_rows, p

STRUCTURE = OUT/"STRUCTURAL_READBACK.json"
TERMINAL = OUT/"NATIVE_TERMINAL_READBACK.json"
ARITHMETIC = OUT/"arithmetic"
RESULT = OUT/"RESULT.json"
COLUMNS = ("period_id","security_id","source_id","component_id","status","raw_tag",
           "raw_bits","raw_integer","deps_tag","clock","contract","path","envelope","evidence")
TABLES = {"clock","contract","envelope","evidence_refs","facts","path_refs","shared"}
REFERENCES = {"clock":"clock","contract":"contract","path":"path_refs","envelope":"envelope","evidence":"evidence_refs"}


def input_boundary():
    cal = p.prior.read(p.RUN/"PREFLIGHT.json")["calendar"]
    permitted_calendar = Path(cal["path"])

    def audit(event,args):
        assert event != "fcntl.flock", "independent receipt cannot take the shared lock"
        if event != "open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            assert path.is_relative_to(OUT), ("outside independent receipt output",path)
        if path.suffix in {".parquet",".npy",".npz",".gz",".zip"} and path.is_relative_to(p.prior.FACTOR):
            assert path == permitted_calendar, ("outside sealed candidate",path)

    sys.addaudithook(audit)


def safe_terminal():
    proof = p.prior.read(TERMINAL)
    rows = journal_rows()
    lease = acquisition(rows)
    assert proof["status"] == "NATIVE_STAGES_CLOSED_AND_OWNER_RELEASE_OBSERVED"
    assert proof["acquisition"] == lease and proof["journal"] == p.prior.pin(JOURNAL)
    assert p.prior.process_identity(PID) != tuple(lease["identity"])
    assert proof["original_readback"] == p.prior.pin(p.RUN/"READBACK.json")
    for phase in [*proof["native_compute"],proof["native_check"]]:
        assert phase["native_exit"] == 0
        for ref in (phase["launch"],phase["exit"]):
            assert p.prior.pin(Path(ref["path"])) == ref
    return proof


def hash_path(ref, expected):
    assert ref["path"] == str(expected) and expected.resolve(strict=True) == expected
    assert expected.is_relative_to(p.RUN)
    assert p.prior.pin(expected) == ref
    return expected


def verified_structure(terminal):
    manifest = p.prior.read(p.RUN/"PREFLIGHT.json")
    prep = p.prior.read(p.RESULT)
    for ref in prep["deliverables"]+prep["source_code"]:
        assert p.prior.pin(Path(ref["path"])) == ref
    dates = manifest["target_days"]
    targets = p.prior.read(p.RUN/"TARGETS.json")
    assert targets["targets"][str(p.NATIVE)] == dates and len(dates) == 252
    appointments = {a["observation_session"]:a for a in targets["appointments"]}
    assert set(dates) <= appointments.keys()
    pairs = set(map(tuple,p.prior.read(p.RUN/"PRESPECIFIED_READY.json")["catalog_components"]))
    assert len(pairs) == 316 and len({r[0] for r in pairs}) == 265

    base = p.RUN/"runs"/str(p.NATIVE)
    inner = base/str(p.NATIVE)
    readback = p.prior.read(p.RUN/"READBACK.json")
    root = p.prior.read(hash_path(readback["record"]["ready"],base/"READY.json"))
    native = p.prior.read(hash_path(root["natives"][0],inner/"READY.json"))
    assert len(root["natives"]) == 1
    assert readback["record"] == dict(native=p.NATIVE,keys=79632,samples=0,ready=p.prior.pin(base/"READY.json"))
    assert readback["structure_differences"] == readback["numeric_differences"] == 0
    assert readback["producer_formula_calls"] == 0 and not readback["sampled_keys"]
    expected_binding = dict(chunk_days=4,format="NATIVE_SHARED_COMPACT_V1",mode="prepared_real",
                            input=manifest["production_binding"],schedule=p.E.digest({str(p.NATIVE):dates}),scope=[p.NATIVE])
    assert expected_binding == root["binding"] == native["binding"] == p.prior.read(base/"SCOPE.json")
    assert root["effects"] is False and native["keys"] == root["keys"] == 79632
    window = p.prior.pin(inner/"coordinate_window.parquet")
    offset_order = list(reversed(range(0,len(dates),4)))
    assert len(native["blocks"]) == len(offset_order) == 63

    overall, all_keys, pinned = Counter(), set(), []
    for ref,offset in zip(native["blocks"],offset_order,strict=True):
        block = inner/f"block_{offset:03d}"
        commit = p.prior.read(hash_path(ref,block/"COMMIT.json"))
        part_days = dates[offset:offset+4]
        assert commit["binding"] == expected_binding and commit["native"] == p.NATIVE and commit["window"] == window
        assert commit["dates"] == part_days and commit["keys"] == 1264
        assert set(commit["tables"]) == TABLES
        paths = {name:hash_path(commit["tables"][name],block/(name+".parquet")) for name in TABLES}
        pinned.extend(commit["tables"].values())
        facts = ParquetFile(paths["facts"]).read(columns=COLUMNS).to_pylist()
        clocks = [json.loads(row["wire"]) for row in ParquetFile(paths["clock"]).read(columns=["wire"]).to_pylist()]
        sizes = {field:ParquetFile(paths[table]).metadata.num_rows for field,table in REFERENCES.items()}
        counts, keys = Counter(), set()
        for row in facts:
            day = row["period_id"]
            assert row["security_id"] == f"SHARADAR:{p.NATIVE}" and day in part_days
            key = (day,row["source_id"],row["component_id"])
            assert key not in keys and key not in all_keys
            keys.add(key)
            counts[row["status"]] += 1
            assert all(0 <= row[k] < sizes[k] for k in REFERENCES if k != "path")
            assert row["deps_tag"] in (0,1,2) and (row["path"] is not None) == (row["deps_tag"] == 2)
            if row["path"] is not None:
                assert 0 <= row["path"] < sizes["path"]
            clock = clocks[row["clock"]]
            assert clock["observation_endpoint"] == day and clock["actual_published_at"] is None
            assert clock["actual_available_at"] is None
            assert datetime.fromisoformat(clock["qualification_asof_at"]) == datetime.fromisoformat(appointments[day]["qualification_asof_at"])
            assert datetime.fromisoformat(clock["signal_available_at"]) <= datetime.fromisoformat(appointments[day]["score_at"])
            if row["status"] == "FINITE":
                assert row["raw_tag"] in (2,3)
                if row["raw_tag"] == 2:
                    value, = unpack(">d",pack(">Q",row["raw_bits"]))
                    assert math.isfinite(value)
                else:
                    assert type(row["raw_integer"]) is int
            else:
                assert row["status"] in ("SOURCE_NULL","HELD") and row["raw_tag"] in (0,1)
        assert keys == {(d,a,b) for d in part_days for a,b in pairs}
        assert dict(counts) == commit["states"] and len(facts) == len(keys)
        all_keys.update(keys)
        overall.update(counts)
    assert len(all_keys) == 79632 and len(pinned) == len({r["path"] for r in pinned}) == 441
    assert dict(overall) == root["states"] == native["states"] == readback["states"]
    report = dict(status="PASS_FROZEN_STRUCTURAL_READBACK",native=p.NATIVE,at=p.wave.now(),structural_differences=0,
                  table_hashes=pinned,block_count=63,dates=252,distinct_coordinates=79632,observed_states=dict(overall),
                  terminal=p.prior.pin(TERMINAL),original_readback=terminal["original_readback"],
                  native_ready=p.prior.pin(inner/"READY.json"),coordinate_window=window,original_numeric_samples=0,
                  validated_clock_fields="observation date, model qualification, score cutoff, and unset actual availability",
                  strict_first_availability_proven=False)
    p.prior.write(STRUCTURE,report)
    return report


def verified_arithmetic():
    source = p.WORK/"handoff_recheck/arithmetic_diagnostics.py"
    spec = spec_from_file_location("_price265_source_diagnostics",source)
    diagnostics = module_from_spec(spec)
    spec.loader.exec_module(diagnostics)
    domain = diagnostics.inspect_sealed()
    p.prior.write(OUT/"SOURCE_DIAGNOSTICS.json",domain)
    if domain["status"] != "SOURCE_READY_FOR_SUPPLEMENT":
        return dict(status="ISSUES_SOURCE_REVIEW",executed_real_comparisons=0,results=[])
    candle, rolling = diagnostics.load_methods()
    candle.OUTPUT = rolling.OUTPUT = ARITHMETIC
    ARITHMETIC.mkdir()
    evidence = []
    for mode,entry,filename,count,diff in (
        ("candle",candle.main,"VERIFICATION.json","checked_keys","difference_count"),
        ("rolling_lag",rolling.main,"ROLLING_VERIFICATION.json","count","mismatch_count"),
    ):
        code, error = 0,None
        try:
            entry()
        except SystemExit as e:
            code = int(e.code)
        except (AssertionError,KeyError,ValueError,FileNotFoundError) as e:
            code,error = 1,repr(e)
        path = ARITHMETIC/filename
        item = p.prior.read(path) if path.is_file() else {}
        evidence.append(dict(family=mode,exit_code=code,error=error,
                             checked=item.get(count,0),differences=item.get(diff),receipt=p.prior.pin(path) if item else None,
                             max_abs_error=max(item["max_absolute_error_by_factor"].values()) if item else None))
    passed = all(row["exit_code"] == row["differences"] == 0 for row in evidence)
    total = sum(row["checked"] for row in evidence)
    if passed:
        assert [row["checked"] for row in evidence] == [2268,3024] and total == 5292
    return dict(status="PASS_INDEPENDENT_FROZEN_SUBSET" if passed else "ISSUES_INDEPENDENT_SUBSET",
                executed_real_comparisons=total,original_prespecified_samples=0,results=evidence,
                formula_code_sources=diagnostics.p.prior.read(p.WORK/"INDEPENDENT_ARITHMETIC_PLAN.json")["method_sources"],
                all_keys_independent_arithmetic=False)


def receive():
    terminal = safe_terminal()
    input_boundary()
    coordinator = p.PARALLEL.parent/"同步记录/2026-12-08_V1.2_日频53月频33正式入账及技术192707启动.json"
    initial = p.prior.read(coordinator)
    assert initial["technical_terminal_at_read"] is None
    assert initial["technical_lock_event"] == terminal["acquisition"]
    first = initial["technical_first_invocation"]
    assert first["terminal_status"] == 1 and first["acquired_lock"] is False
    structure = verified_structure(terminal)
    math_proof = verified_arithmetic()
    previous = p.prior.read(p.WAVE8/"EXECUTION_RESULT.json")["bucket"]
    assert previous["verified_keys"] == 807064 and previous["remaining_natives"][0] == p.NATIVE
    total = previous["verified_keys"]+structure["distinct_coordinates"]
    passed = math_proof["status"] == "PASS_INDEPENDENT_FROZEN_SUBSET"
    outcome = dict(status="PASS" if passed else "ISSUES",at=p.wave.now(),native=p.NATIVE,scope_id=p.prior.SCOPE_ID,
                   phase="INDEPENDENT_RECEIPT_ONLY",original_plan=p.prior.pin(p.RESULT),
                   coordinator_original_start_record=p.prior.pin(coordinator),first_attempt_preserved=first,
                   task_keys=["F03-03","02:F03-03"],native_terminal=p.prior.pin(TERMINAL),
                   structural=p.prior.pin(STRUCTURE),source_diagnostics=p.prior.pin(OUT/"SOURCE_DIAGNOSTICS.json"),
                   acquired=terminal["acquisition"],release=terminal["release_observation"],
                   compute_pids=[r["pid"] for r in terminal["native_compute"]],check_pid=terminal["native_check"]["pid"],
                   new_structural_keys=79632,independent_arithmetic=math_proof,
                   native_original_prespecified_numeric_samples=0,complete_bucket_year=False,
                   local_coverage=dict(keys=total,target_keys=2877496,natives=13,target_natives=38,
                                       remaining_natives=25,remaining_keys=2877496-total),
                   original_raw_quote_reads=0,shared_lock_attempts=0,production_invocations=0,
                   formal_batch_years_added=0,formal_keys_added=0,formal_ledger_writes=0,clickup_writes=0,
                   executed_argv=list(sys.orig_argv),
                   evidence=[p.prior.pin(f) for f in sorted(OUT.rglob("*")) if f.is_file() and f!=RESULT])
    p.prior.write(RESULT,outcome)
    print(json.dumps(dict(status=outcome["status"],result=p.prior.pin(RESULT),math=math_proof,
                          bucket=outcome["local_coverage"]),ensure_ascii=False))
    return 0 if passed else 2


if __name__ == "__main__":
    try:
        sys.exit(receive())
    except (AssertionError,ValueError,KeyError,FileNotFoundError) as error:
        p.prior.write(OUT/"INDEPENDENT_READBACK_FAILURE.json",
                      dict(at=p.wave.now(),error=repr(error),lock_attempts=0,ledger_writes=0))
        raise
