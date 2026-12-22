"""Exercise a narrow C39 STD correction without installing it or invoking production."""
import ast
from collections import defaultdict
from csv import DictReader
from difflib import unified_diff
from gzip import open as gzopen
from importlib.util import module_from_spec, spec_from_file_location
import json
import math
from pathlib import Path
import re
from statistics import stdev
from struct import pack, unpack
import sys

from pyarrow.parquet import ParquetFile

OUT = Path(__file__).resolve().parent
sys.path.insert(0,str(OUT.parent))
from receive import STRUCTURE, p, safe_terminal

SHELF = p.prior.FACTOR/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
OWNER = SHELF/"C_有限窗口135共享上下文_v39"
COMPONENT = OWNER/"component.py"
FORMULA = "Std($close, 5)/$close"
INSERTION = """   if sid == 'QLIB::STD' and route['parameters']['formula'] == 'Std($close, 5)/$close' and raw is not None and math.isfinite(raw):
    closes = inputs['close'][-5:]
    if len(closes) == 5 and closes[-1] is not None and math.isfinite(closes[-1]) and closes[-1] > 0 and all(value == closes[-1] for value in closes):
     raw = 0.0
"""
SITE = "  elif sid=='QLIB::WVMA'and 'WVMA_EXACT'in route['project_version']:raw=named('wvma').evaluate(inputs,route['parameters']['parameter'])[-1]\n"


class InputContext:
    def __init__(self,rows,held=False):
        self.values = rows
        self.q = {"index":len(rows)-1}
        self.held = held
        self.dependencies = None

    def leafs(self,dep):
        self.dependencies = {field:sorted(offsets) for field,offsets in dep.items()}

    def get(self,field,index,record=False):
        assert field == "close" and record is False
        return self.values[index]


def emit(route,ctx,raw,reason):
    return dict(source_id=route["_sid"], raw=raw, reason=reason, dependencies=ctx.dependencies, held=ctx.held)


def git_path(path):
    return str(path.relative_to(p.prior.ROOT))


def frozen_component():
    scoped_doc = SHELF/"A_PRICE265跨日期人工供给_v62/delivery_manifest.json"
    scoped = p.prior.read(scoped_doc)
    closure = p.prior.read(OWNER/"runtime_bindings.json")
    close_ref = closure["named"]["close"]
    path = Path(close_ref["path"])
    assert p.prior.pin(path) == close_ref
    for ref in scoped.get("files",[]):
        if ref.get("relative_path") == "scoped.py":
            scope_pinned = p.prior.pin(scoped_doc.parent/"scoped.py")
            assert scope_pinned["sha256"] == ref["sha256"]
    scope_source = scoped_doc.parent/"scoped.py"
    assert "'component.py'" in scope_source.read_text() or '"component.py"' in scope_source.read_text()
    spec = spec_from_file_location("_exact_pinned_close_operator",path)
    upstream = module_from_spec(spec)
    spec.loader.exec_module(upstream)
    old = COMPONENT.read_text()
    assert old.count(SITE) == 1 and "def evaluate(route,ctx):" in old
    modified = old.replace(SITE, INSERTION+SITE, 1)
    names = dict(ast=ast,re=re,defaultdict=defaultdict,math=math,named=lambda name: {"close":upstream}[name],emit=emit)
    call = []
    for content in (old,modified):
        tree = ast.parse(content)
        methods = [node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name in {"evaluate","qdeps"}]
        assert {node.name for node in methods} == {"evaluate","qdeps"}
        ns = names.copy()
        exec(compile(ast.Module(body=methods,type_ignores=[]),str(COMPONENT)+":isolated_std_probe","exec"),ns)
        call.append(ns["evaluate"])
    return old,modified,call,close_ref,p.prior.pin(OWNER/"runtime_bindings.json")


def closed_inputs():
    pref = p.prior.read(p.RUN/"PREFLIGHT.json")
    readback = p.prior.read(p.RUN/"READBACK.json")
    ref = readback["source_frame"]
    source = Path(ref["path"])
    assert source.is_relative_to(p.RUN) and p.prior.pin(source) == ref
    calendar = Path(pref["calendar"]["path"])
    assert p.prior.pin(calendar) == pref["calendar"]
    with gzopen(calendar,"rt",newline="") as stream:
        schedule = [r["session_date"] for r in DictReader(stream)]
    position = {day:i for i,day in enumerate(schedule)}
    values = {r["date"].isoformat():r["close"] for r in ParquetFile(source).read(columns=["date","close"]).to_pylist()}
    stored = {}
    structure = p.prior.read(STRUCTURE)
    for ref_fact in structure["table_hashes"]:
        path = Path(ref_fact["path"])
        if path.name != "facts.parquet":
            continue
        assert path.is_relative_to(p.RUN) and p.prior.pin(path) == ref_fact
        rows = ParquetFile(path).read(columns=["period_id","source_id","raw_tag","raw_bits","security_id"]).to_pylist()
        for row in rows:
            name = row["source_id"]
            if name in {"QLIB::STD","QLIB::MA"}:
                assert row["raw_tag"] == 2 and row["security_id"] == f"SHARADAR:{p.NATIVE}"
                stored[row["period_id"],name] = row["raw_bits"]
    assert len(stored) == 504
    return pref["target_days"],schedule,position,values,stored,ref


def call(entry,route,window,held=False):
    actual, = entry(route,InputContext(window,held))
    return actual


def same_raw(a,b):
    if a is None or b is None:
        return a is b
    return pack(">d",a) == pack(">d",b)


def same_metadata(a,b):
    return {k:v for k,v in a.items() if k!="raw"} == {k:v for k,v in b.items() if k!="raw"}


def rehearse(before,after,route):
    almost = math.nextafter(7.25,math.inf)
    fixtures = [
        ("constant", [7.25]*5, False,0.0),
        ("near_constant", [7.25]*4+[almost], False,None),
        ("normal", [6.0,7.0,8.0,9.0,10.0], False,None),
        ("missing_close", [7.25,None,7.25,7.25,7.25], False,None),
        ("fewer_than_five", [7.25]*4, False,None),
        ("held_dependency", [7.25]*5, True,None),
        ("nonpositive_close", [-7.25]*5, False,None),
        ("infinite_close", [float("inf")]*5, False,None),
        ("zero_denominator", [0.0]*5, False,None),
    ]
    observed = {}
    for name,window,held,require in fixtures:
        start = call(before,route,window,held)
        finish = call(after,route,window,held)
        assert same_metadata(start,finish)
        assert same_raw(finish["raw"],start["raw"] if require is None else require)
        observed[name] = dict(same_output_state=True, raw_before=start["raw"],raw_after=finish["raw"])
    return observed


def test():
    terminal = safe_terminal()
    initial = p.prior.read(OUT.parent/"RESULT.json")
    assert initial["status"] == "ISSUES"
    std = p.prior.read(OUT.parent/"STD_DIAGNOSTIC.json")
    assert std["bit_exact_200_session_operator_replays"] == 252 and len(std["mathematical_mismatches"]) == 3
    old,modified,(before,after),kernel,bindings = frozen_component()
    routes_doc = OWNER/"routes135.json"
    routes = {row["_sid"]:row for row in p.prior.read(routes_doc)["routes"] if row["_sid"] in {"QLIB::STD","QLIB::MA"}}
    assert routes["QLIB::STD"]["kind"] == routes["QLIB::MA"]["kind"] == "close_series"
    assert routes["QLIB::STD"]["parameters"]["formula"] == FORMULA
    days,schedule,index,values,stored,source = closed_inputs()
    tolerance = p.prior.read(p.RUN/"EXPECTED_READY.json")["tolerance"]
    change, anchors, baseline_bits, new_within = [], [], 0,0
    ma_unchanged = 0
    for day in days:
        end = index[day]
        calendar = schedule[end-199:end+1]
        assert calendar[-1] == day and len(calendar) == 200
        closes = [values.get(d) for d in calendar]
        for sid,route in routes.items():
            pre = call(before,route,closes)
            post = call(after,route,closes)
            assert same_metadata(pre,post) and pre["held"] is False
            original_value, = unpack(">d",pack(">Q",stored[day,sid]))
            baseline_bits += same_raw(original_value,pre["raw"])
            if sid == "QLIB::MA":
                ma_unchanged += same_raw(pre["raw"],post["raw"])
                continue
            literal = stdev(closes[-5:])/closes[-1]
            new_within += math.isclose(post["raw"],literal,abs_tol=tolerance["abs"],rel_tol=tolerance["rel"])
            if not same_raw(pre["raw"],post["raw"]):
                assert len(set(closes[-5:])) == 1 and post["raw"] == literal == 0.0
                change.append(dict(date=day,unmodified=pre["raw"],candidate=post["raw"],close=closes[-1],
                                   dependency_count=len(post["dependencies"]["close"]),status_reason=post["reason"]))
            else:
                anchors.append(day)
    assert baseline_bits == 504 and ma_unchanged == new_within == 252
    assert len(anchors) == 249 and {x["date"] for x in change} == {x["date"] for x in std["mathematical_mismatches"]}
    fixtures = rehearse(before,after,routes["QLIB::STD"])
    assert len(fixtures) == 9
    patch = OUT/"C39_STD5_constant_window_candidate.patch"
    with patch.open("x",encoding="utf-8") as stream:
        stream.writelines(unified_diff(old.splitlines(keepends=True),modified.splitlines(keepends=True),
                                      fromfile="a/"+git_path(COMPONENT),tofile="b/"+git_path(COMPONENT),n=4))
    parent_wait = p.WORK/"MODERATOR_PARENT_WAIT.json"
    parent = p.prior.read(parent_wait)
    return dict(status="ISSUES_ORIGINAL_RETAINED_REPAIR_CANDIDATE_VERIFIED_IN_ISOLATION",at=p.wave.now(),
                native=p.NATIVE,first_independent_failure=p.prior.pin(OUT.parent/"RESULT.json"),
                exact_reproduction=p.prior.pin(OUT.parent/"STD_DIAGNOSTIC.json"),
                coordinator_parent_wait=p.prior.pin(parent_wait),main_native_pid=terminal["acquisition"]["pid"],
                coordinator_parent_details=parent,patch=p.prior.pin(patch),frozen_target_file=p.prior.pin(COMPONENT),
                acceptance_path=p.prior.pin(STRUCTURE),close_operator=kernel,operator_bindings=bindings,
                route_catalog=p.prior.pin(routes_doc),frozen_source_frame=source,original_tolerance=tolerance,
                original_qllib_path_recreated_exact_bits=baseline_bits,
                std_candidate_mathematical_agreement=252,std_unmodified_non_changed_keys=len(anchors),
                ma_unchanged=ma_unchanged,changed_std=change,synthetic_edge_cases=fixtures,
                original_failure_still_open=True,candidate_adopted=False,original_production_rerun=False,
                customer_scope_writes=0,shared_lock_attempts=0,formal_ledger_writes=0,clickup_writes=0,
                remaining=["Review and explicitly version the C39 candidate and its transitive pins",
                           "Test the updated frozen producer on an isolated authorized task before adopting outputs",
                           "Keep the three actual original differences open until production-level revalidation"],
                command=list(sys.orig_argv))


if __name__ == "__main__":
    result = test()
    dest = OUT/"RESULT.json"
    p.prior.write(dest,result)
    print(json.dumps(dict(receipt=p.prior.pin(dest),baseline=result["original_qllib_path_recreated_exact_bits"],
                          corrected=result["changed_std"],std_candidate=result["std_candidate_mathematical_agreement"]),
                     ensure_ascii=False))
