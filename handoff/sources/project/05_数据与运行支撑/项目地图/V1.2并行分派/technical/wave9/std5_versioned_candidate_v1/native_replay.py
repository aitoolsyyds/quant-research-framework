"""Load a versioned C39 evaluator into the real, sealed single-native PRICE265 context."""
import ast
from copy import deepcopy
from datetime import date, datetime, timedelta
import json
import math
import os
from pathlib import Path
import sys
from types import SimpleNamespace

WORK = Path(__file__).resolve().parent
WAVE = WORK.parent
sys.path.insert(0, str(WAVE))
import prepare as p

PRIOR = WAVE/"independent_receipt"
ORIGINAL = p.RUN/"runs"/str(p.NATIVE)
ORIGINAL_NATIVE = ORIGINAL/str(p.NATIVE)
VERSION = "PRICE265_STD5_CONSTANT_WINDOW_CANDIDATE_V1"
EARLIER = PRIOR/"repair_candidate/RESULT.json"
COMPONENT = WORK/"component.py"
MANIFEST = WORK/"VERSION_MANIFEST.json"
REPLAY = WORK/"NATIVE_REPLAY.json"
PATCH_SITE = "  elif sid=='QLIB::WVMA'and 'WVMA_EXACT'in route['project_version']:raw=named('wvma').evaluate(inputs,route['parameters']['parameter'])[-1]\n"


def read_ref(ref):
    path = Path(ref["path"])
    assert p.prior.pin(path) == ref
    return path


def original_closed():
    initial = p.prior.read(PRIOR/"RESULT.json")
    wait = p.prior.read(WAVE/"MODERATOR_PARENT_WAIT.json")
    assert initial["status"] == "ISSUES" and wait["exit_code"] == 0
    assert p.prior.process_identity(wait["pid"]) != tuple(wait["identity"])
    failures = p.prior.read(PRIOR/"arithmetic/ROLLING_VERIFICATION.json")
    assert failures["mismatch_count"] == 3 and failures["count"] == 3024
    assert p.prior.read(p.RUN/"EXPECTED_READY.json")["tolerance"] == {"abs":1e-12,"rel":1e-12}
    return initial, failures


def boundary():
    calendar = Path(p.prior.read(p.RUN/"PREFLIGHT.json")["calendar"]["path"])
    def audit(event,args):
        assert event != "fcntl.flock", "isolated version has no production lease"
        if event != "open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            assert path.is_relative_to(WORK), ("unexpected write",path)
        if path.is_relative_to(p.prior.FACTOR) and path.suffix in {".parquet",".npz",".npy",".gz",".zip"}:
            assert path == calendar, ("original price archive/prepared body not allowed",path)
        if path.is_relative_to(WAVE) and path.suffix == ".parquet":
            assert path.is_relative_to(ORIGINAL) or path.is_relative_to(WORK)
    sys.addaudithook(audit)


def candidate_source():
    existing = p.prior.read(EARLIER)
    original = read_ref(existing["frozen_target_file"])
    patch = read_ref(existing["patch"])
    text = original.read_text()
    assert text.count(PATCH_SITE) == 1
    additions = [line[1:] for line in patch.read_text().splitlines(keepends=True)
                 if line.startswith("+") and not line.startswith("+++")]
    assert len(additions) == 4
    amended = text.replace(PATCH_SITE,"".join(additions)+PATCH_SITE,1)
    old_tree,new_tree = ast.parse(text),ast.parse(amended)
    old_eval, = (node for node in old_tree.body if isinstance(node,ast.FunctionDef) and node.name=="evaluate")
    new_eval, = (node for node in new_tree.body if isinstance(node,ast.FunctionDef) and node.name=="evaluate")
    assert ast.dump(old_eval) != ast.dump(new_eval)
    assert [ast.dump(x) for x in old_tree.body if x is not old_eval] == [ast.dump(x) for x in new_tree.body if x is not new_eval]
    if COMPONENT.exists():
        assert COMPONENT.read_text() == amended
    else:
        with COMPONENT.open("x",encoding="utf-8") as stream:
            stream.write(amended)
    return existing["frozen_target_file"],existing["patch"],new_eval


def runtime():
    p.launch.configure(p.NATIVE)
    adapter = p.E.g.bound("adapter",p.RUN)
    annual,entry,book,base,req,spec,oracle,targets = adapter.basis(p.NATIVE)
    batch,codec,rt,_ = base.runtime(req)
    core,_,api,bridge,checkpoint,_ = rt
    source_frame = ORIGINAL_NATIVE/"source_frame"
    boundary_doc = p.prior.read(source_frame/"BOUNDARY.json")
    original_readback = p.prior.read(p.RUN/"READBACK.json")
    assert p.prior.pin(source_frame/"window.parquet") == original_readback["source_frame"]
    old_binding = p.prior.read(ORIGINAL/"SCOPE.json")
    dated = old_binding | {"native":p.NATIVE,"end":targets[p.NATIVE][-1]}
    raw,_ = checkpoint.load(source_frame,dated)
    assert set(raw) == {p.NATIVE}
    carrier = base.obj(req["native_index"])
    first,last = carrier["accepted_range"]
    calendar = [row for row in core.as_sessions(base.consume(req["calendar"],2<<20))
                if first<=row["date"]<=last and row["date"]<=dated["end"]]
    observed,opening = bridge.cache_rows(raw[p.NATIVE],p.NATIVE,(calendar[0]["date"],dated["end"]),api,origin=api.origin)
    provenance = dict(origin=api.origin,snapshot=req["snapshot"],calendar_id=api.origin_prefix+"CAL_"+req["calendar"]["sha256"],
                      open_projection_sha=req["native_index"]["sha256"],base_supply_sha=req["input_manifest_sha256"])
    bound = annual.PRODUCER.D74Boundary(**boundary_doc["boundary"])
    assert bound.native_id==p.NATIVE and bound.coverage_end==dated["end"]
    assert bound.verified_frame_set_sha256 == annual.PRODUCER.digest(boundary_doc["windows"])
    assert bound.qualification_target_sha256 == req["target_sha256"]
    assert api.origin == "REAL"
    return SimpleNamespace(annual=annual,entry=entry,book=book,base=base,req=req,spec=spec,oracle=oracle,
        targets=targets,batch=batch,codec=codec,rt=rt,core=core,api=api,checkpoint=checkpoint,
        calendar=calendar,observed=observed,opening=opening,provenance=provenance,frame=bound,
        windows=boundary_doc["windows"],source=original_readback["source_frame"])


def evaluate_endpoint(runtime, day, observed_override=None, sources=("QLIB::STD","QLIB::MA")):
    _,slots,obs,opens = runtime.annual.PRODUCER.clip(runtime.frame,runtime.calendar,runtime.observed,runtime.opening,
                                                  runtime.windows,day)
    if observed_override is not None:
        obs.update(observed_override)
    runner = runtime.batch.NativePrefix(runtime.rt,p.NATIVE,slots,obs,opens,runtime.provenance)
    rows = runner.rows([runtime.spec["appointments"][day]],[day],list(sources))
    assert len(rows) == len(sources)
    return {row["source_id"]:row for row in rows}


def boundary_cases(rt, baseline, changed):
    day = "2010-12-03"
    dates = [date.fromisoformat(x["date"]) for x in rt.calendar]
    position = dates.index(date.fromisoformat(day))
    windows = dates[position-4:position+1]

    def mutation(kind):
        chosen = windows if kind == "all_close_missing" else windows[:1]
        rows = {key:deepcopy(rt.observed[key]) for key in chosen}
        for row in rows.values():
            if kind in {"all_close_missing","one_close_missing"}:
                row["values"]["close"]=None
                row["observed_null"].append("close")
            if kind == "unknown_clock":
                row["assumed_available_at"]=None
            if kind == "late_clock":
                clock = datetime.fromisoformat(rt.spec["appointments"][day]["score_at"])
                row["assumed_available_at"]=(clock+timedelta(seconds=1)).isoformat()
            if kind == "near_flat":
                row["values"]["close"]=math.nextafter(7.25,math.inf)
        return rows

    reports = []
    for case in ("all_close_missing","one_close_missing","unknown_clock","late_clock","near_flat"):
        subset = mutation(case)
        outcomes=[]
        for evaluate in (baseline,changed):
            rt.api.engine.finite.evaluate = evaluate
            results=evaluate_endpoint(rt,day,subset,("QLIB::STD",))
            outcomes.append(results["QLIB::STD"])
        old,new=outcomes
        assert rt.core.wire(old)==rt.core.wire(new), case
        state = new["status"]
        if case in {"unknown_clock","late_clock"}:
            assert state == "HELD" and new["raw"] is None
        if case == "all_close_missing":
            assert state == "SOURCE_NULL" and new["raw"] is None
        reports.append(dict(case=case,state=state,reason=new["reason_codes"],observed_raw=new["raw"],
                            actual_available_at=new["actual_available_at"],unchanged=True))
    rt.api.engine.finite.evaluate = changed
    return reports


def load_candidate(rt, node):
    original = rt.api.engine.finite.evaluate
    original_globals = original.__globals__
    assert Path(original_globals["__file__"]) == Path(p.prior.read(EARLIER)["frozen_target_file"]["path"])
    bound = {}
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(COMPONENT),"exec"),original_globals,bound)
    updated = bound["evaluate"]
    assert updated.__globals__ is original_globals
    assert rt.api.engine.finite.emit is original_globals["emit"]
    rt.api.engine.finite.evaluate = updated
    return original,updated


def replay(smoke=False):
    initial,failures=original_closed()
    boundary()
    target, patch, node=candidate_source()
    rt=runtime()
    before,after=load_candidate(rt,node)
    dates=rt.targets[p.NATIVE] if not smoke else ["2010-12-03"]
    results={}
    for day in dates:
        results[day]=evaluate_endpoint(rt,day)
    probes=boundary_cases(rt,before,after)
    assert results["2010-12-03"]["QLIB::STD"]["raw"] == 0.0
    control=dict(version=VERSION,scope=p.TASK,original_c39=target,loaded_candidate=p.prior.pin(COMPONENT),
                 prior_diff=patch,edition_used_by_c39_evaluate=p.prior.pin(COMPONENT),
                 dispatch=p.prior.pin(Path(rt.batch.__file__)),upstream_source=p.prior.pin(Path(rt.core.__file__)),
                 original_failure=p.prior.pin(PRIOR/"RESULT.json"),original_native_readback=p.prior.pin(p.RUN/"READBACK.json"),
                 sealed_input=rt.source,calendar=rt.req["calendar"],frozen_model_identity=rt.req["input_manifest_sha256"],
                 frozen_tolerance=rt.oracle["tolerance"],
                 shadow_only=True,production_request_exists=False,approved_for_official_adoption=False)
    if not smoke:
        p.prior.write(MANIFEST,control)
    dest = WORK/("NATIVE_SMOKE.json" if smoke else "NATIVE_REPLAY.json")
    p.prior.write(dest,dict(status="ISOLATED_REAL_CONTEXT_EVALUATED",mode="smoke" if smoke else "all_target_dates",
                            original_c39_api_preserved=True,non_target_control="QLIB::MA",dates=len(results),rows=results,
                            original_disagreement_count=failures["mismatch_count"],source_boundary_probes=probes,
                            manifest=control if smoke else p.prior.pin(MANIFEST),command=list(sys.orig_argv)))
    print(json.dumps(dict(result=p.prior.pin(dest),dates=len(results),probes=[x["state"] for x in probes]),ensure_ascii=False))


if __name__ == "__main__":
    mode,=sys.argv[1:]
    assert mode in {"smoke","replay"}
    replay(mode=="smoke")
