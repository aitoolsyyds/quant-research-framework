"""Focused synthetic coverage for the shared MONTH61 entry point."""
from collections import Counter
import copy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa

import thinrunner as runner
import artificial_fixture
from batch_axis import make_plan


def rejects(call, message):
    try:
        call()
    except ValueError as error:
        assert str(error).startswith(message), str(error)
    else:
        raise AssertionError(f"Expected {message}")


def verify_release_gate():
    with TemporaryDirectory(dir=runner.H) as directory:
        root = Path(directory)
        receipt = root / "scoped_release.json"
        for bucket, year in ((0,2010),(27,2024)):
            scope = dict(profile=runner.PROFILE,real_factor_execution_released=True,
                         checkpoint_schema_version=runner.COMMIT_VERSION,verifier_sha256=runner.VERIFIER_SHA,
                         launcher_sha256=runner.LAUNCHER_SHA,batch_axis_code_sha256=runner.AXIS_CODE_SHA,
                         runtime_config_sha256=runner.RUNTIME_SHA,peak_rss_cap_bytes=runner.RSS_CAP,
                         empty_history_unit_members=runner.A89_UNITS,bucket=bucket,year=year,
                         run_path=str(root),released_phases=["baseline"],batch_plan={"path":str(root/"axis.json")},
                         prepared_manifest={"path":str(root/"input.json")},
                         independent_input_acceptance_sha256="a"*64, independent_expectations_sha256="b"*64)
            args = SimpleNamespace(bucket=bucket,year=year,phase="baseline",batch_plan=root/"axis.json",
                                   prepared_manifest=root/"input.json")
            digest=runner.sha(runner.canonical(scope))
            with patch.object(runner,"CTL",root), patch.dict(os.environ, A73_FIRST_YEAR_RELEASE_SHA256=digest):
                assert runner.future_release(SimpleNamespace(json=lambda p,h: scope),receipt,args,root)==scope
                bad=dict(scope,empty_history_unit_members={})
                rejects(lambda: runner.future_release(SimpleNamespace(json=lambda p,h: bad),receipt,args,root),
                        "EXPLICIT_REAL_MONTH61_BATCH_AND_PREPARED_INPUT_REQUIRED")


def main():
    verify_release_gate()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    new_io, old_io = runner.Inputs(), runner.Inputs()
    _, c, projection, _, _, schema = runner.frozen_context(new_io)
    new = runner.calculation_engine(new_io, runner.CALC_ART)
    old_supply=old_io.import_member("_a92_original_comparison_engine",runner.A69,"supply.py")
    old=old_supply.Engine(old_io,runner.CALC_ART)
    owned=runner.H/"run_artificial_27_2024_mixed_v3"
    owned.mkdir()
    plan,cache,sessions,refs,geo,ns,parent=artificial_fixture.packet(
        owned,new_io,c,projection,schema,new,runner.PreparedCache,27,2024,runner.save,runner.persist)
    settings=plan["exact_scope"]
    base,unused=settings["native_ids"]
    overlay=641563
    t=runner.concrete_target(settings,base,"202404")
    table=cache.native(base,settings["scheduled_clocks"]["202412"]["observation_endpoint"])
    identity="c"*64
    empty=table.slice(0,0)
    try:
        rejects(lambda:list(old.calculate(base,empty,sessions,refs,ns,[t],identity)),
                "NATIVE_UNIT_CONTRACT_MISMATCH")
        without=list(new.calculate(base,empty,sessions,refs,ns,[t],identity))
        later_table=table.filter(runner.pc.greater(table["date"],pa.scalar(runner.date(2024,4,30))))
        assert later_table.num_rows>0
        before_listing=list(new.calculate(base,later_table,sessions,refs,ns,[t],identity))
        for run in (without,before_listing):
            assert len(run)==61 and set(r["source_id"] for r in run)==new.catalog.keys()
            assert all(r["state"]=="SOURCE_NULL" and r["raw_value"] is None and
                       r["unit_basis"]==new.catalog[r["source_id"]]["unit"] and
                       r["actual_available_at"] is None for r in run)
        unit_rows=[r for r in without if r.get("reason")=="NO_OBSERVED_INPUT_HISTORY"]
        assert unit_rows and all(not r["dependency_locators"] and r["latest_input_available_at"] is None
                                 for r in unit_rows)
        populated_old=list(old.calculate(base,table,sessions,refs,ns,[t],identity))
        populated_new=list(new.calculate(base,table,sessions,refs,ns,[t],identity))
        assert len(populated_old)==61 and runner.canonical(populated_old)==runner.canonical(populated_new)
        assert any(r["state"]=="FINITE" for r in populated_new)
        cl={m:dict(observation_endpoint=q["observation_endpoint"],baseline_B53_at=q["observation_ready_at"],
                   score_at=q["signal_available_at"],qualification_model_at=q["qualification_model_clock"],
                   actual_qualification_published_at=None) for m,q in settings["scheduled_clocks"].items()}
        membership={m:sorted(overlay if n==unused else n for n in ids) for m,ids in settings["membership"].items()}
        mixed_plan=make_plan(27,2024,membership,cl,settings["source_ids"])
        scope=mixed_plan["exact_scope"]
        clean={"blocking_input_issues":False,"base_clock_inconsistency_rows":0,"duplicate_native_date_rows":0}
        metadata=dict(status=runner.D74_CLEAN_STATUS)
        runner.require_d74_usable_metadata(metadata,metadata,clean)
        for name,value in (("blocking_input_issues",True),("base_clock_inconsistency_rows",1),
                           ("duplicate_native_date_rows",1)):
            rejects(lambda: runner.require_d74_usable_metadata(metadata,metadata,dict(clean,**{name:value})),
                    "D74_")
        rejects(lambda: runner.require_d74_usable_metadata(dict(status="WITH_INPUT_ISSUES"),metadata,clean),
                "D74_INPUT_STATUS")
        index=dict(observations=cache.index["observations"])
        assert runner.missing_ordinary_overlays(scope,index,runner.D74_CONTRACT,[overlay])==[overlay]
        for invalid in ([],[overlay,overlay],[base]):
            rejects(lambda:runner.missing_ordinary_overlays(scope,index,runner.D74_CONTRACT,invalid),
                    "D74_BASE_NEEDS" if invalid!=[overlay,overlay] else "CANONICAL_UNAVAILABLE")
        touched=copy.deepcopy(index)
        touched["observations"][str(overlay)]={"windows":[]}
        rejects(lambda:runner.missing_ordinary_overlays(scope,touched,runner.D74_CONTRACT,[overlay]),
                "D74_UNAVAILABLE_OVERLAY_CONFLICTS")
        mixed_ns=dict(ns,unavailable_ordinary_overlay_ids=[overlay])
        held_target=runner.concrete_target(scope,overlay,"202412")
        bad_clock=dict(held_target,qualification_model_clock=scope["scheduled_clocks"]["202412"]["observation_ready_at"])
        rejects(lambda:list(runner.held_overlay_rows(new,overlay,empty,sessions,refs,mixed_ns,[bad_clock],identity)),
                "EXACT_UNAVAILABLE_OVERLAY_TARGET_CLOCK")
        rejects(lambda:list(runner.held_overlay_rows(new,overlay,table,sessions,refs,mixed_ns,[held_target],identity)),
                "UNAVAILABLE_ORDINARY_OVERLAY_HAS_PREPARED_ROWS")
        cache.cache_physical_events.clear()
        progress={}
        invocation=runner.run_phase(owned,"baseline",new_io,new,mixed_plan,cache,sessions,refs,geo,mixed_ns,parent,progress)
        assert invocation["counts"]["new_keys"]==1220
        assert invocation["counts"]["unavailable_overlay_keys"]==8*61
        assert len(cache.cache_physical_events)==2
        assert all(Path(event["path"]).stem==str(base) for event in cache.cache_physical_events)
        codec=new_io.import_member("_a92_verify_decoded",runner.A71,"codec.py")
        actual=[]
        for part in sorted((owned/"baseline").iterdir()):
            commit=json.loads((part/"commit.json").read_bytes())
            actual.extend(runner.decoded_microbatch(codec,part,commit,geo))
        assert len(actual)==len({codec.row_key(r) for r in actual})==1220
        held=[r for r in actual if r["native_security_id"]==overlay]
        assert len(held)==488 and all(r["state"]=="HELD" and r["raw_value"] is None and
            r["reason"]=="ORDINARY_OVERLAY_UNAVAILABLE_FOR_EXACT_SCOPE" and not r["dependency_locators"] and
            r["latest_input_available_at"] is None and r["unit_basis"]==new.catalog[r["source_id"]]["unit"]
            for r in held)
        confirmed={codec.row_key(r):r for r in actual if r["native_security_id"]==base}
        expected=list(old.calculate(base,table,sessions,refs,ns,[runner.concrete_target(scope,base,m)
                      for m in scope["months"]],invocation["identity"]))
        for row in expected:
            row["kernel_scope_profile"]=row["scope_profile"]
            row["scope_profile"]=runner.PROFILE
            row["commit_schema_version"]=runner.COMMIT_VERSION
            assert runner.canonical(row)==runner.canonical(confirmed[codec.row_key(row)])
        assert len(confirmed)==len(expected)==732
        result=dict(status="SYNTHETIC_REAL_ENTRY_CONTRACT_AND_MIXED_BATCH_VERIFIED",pid=os.getpid(),
                    release_scope_cases=[[0,2010],[27,2024]],empty_legal_nulls=len(without),
                    late_start_legal_nulls=len(before_listing),normal_source_contract_keys=len(populated_new),
                    preserved_base_rows=len(confirmed),held_overlay_keys=len(held),
                    actual_all_status_counts=Counter(r["state"] for r in actual),
                    owned_fixture_native_frame_reads_during_mixed_batch=2,held_native_frame_reads=0,
                    real_quote_body_opens=0,actual_real_formula_runs=0,effect_calls=0)
        with (runner.H/"verification.json").open("xb") as file:
            file.write(runner.canonical(result)+b"\n")
        print(json.dumps(result,ensure_ascii=False),flush=True)
    finally:
        cache.close()


if __name__=="__main__":
    main()
