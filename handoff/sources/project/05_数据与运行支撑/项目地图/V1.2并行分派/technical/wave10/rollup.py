"""Overlay the accepted 192707 edition on the existing TECH265 reporting snapshot."""
from copy import deepcopy
from difflib import unified_diff

from acceptance import *
from transaction import L, changes, source

REPORT_JSON=REPORTER.with_name("技术265进度_当前.json")
TODO=FACTOR/"02量化研究_全量ToDo清单.md"


def metric(n, keys, denominator):
    return dict(security_years=n,keys=keys,percent=100*keys/denominator)


def overlay(snapshot, formal_axis):
    if not formal_axis or not formal_axis["accepted_security_years"]:
        return snapshot
    record=formal_axis["accepted_security_years"][SECKEY]
    need(formal_axis["native_years"]==1 and formal_axis["registry_keys"]==KEYS
         and formal_axis["additional_unique_structure_keys"]==formal_axis["additional_complete_bucket_year_keys"]==0
         and record["kind"]=="STRUCTURE_WITH_SCOPED_STD5_NUMERIC" and record["direct_std_samples"]==252
         and record["version"]==CADENCE and record["keys"]==KEYS,"EXACT_NATIVE_YEAR_ROLLUP_ACCEPTANCE")
    result=deepcopy(snapshot)
    key=lambda row:(row["native"],row["year"])==(ID,"2010")
    computed,=[r for r in result["computed_rows"] if key(r)]
    structure,=[r for r in result["zero_sample_rows"] if key(r)]
    need(computed["keys"]==structure["keys"]==KEYS and not any(key(r) for r in result["accepted_rows"])
         and structure["output"]==str(LEGACY)
         and computed.get("historical_output",computed["output"])==str(LEGACY),"EXACT_EXISTING_STRUCTURAL_KEY")
    active_output=str(Path(record["active_ready"]["path"]).parent)
    computed.update(output=active_output,historical_output=str(LEGACY),active_version=record["version"])
    original_issue,=[r for r in result["independent_supplement_issues"]
                    if r["native"]==ID and r["scope_id"]==SCOPE]
    need(original_issue["mismatches"]==3 and original_issue["receipt"]==str(OLD_ISSUE),"EXACT_PRIOR_ISSUES")
    original_issue.update(status="HISTORICAL_STD5_FAILURE_SUPERSEDED_FOR_ACTIVE_EDITION",
                          revision=record["active_ready"],original_arithmetic=record["original_source"]["historical_arithmetic"])
    denominator=result["denominator"]["keys"]
    original_numeric=result["acceptance_with_numeric_samples"]
    zero=result["structure_only_zero_numeric_samples"]
    result["current_edition_with_passed_numeric_coverage"]=metric(original_numeric["security_years"]+1,
                                           original_numeric["keys"]+KEYS,denominator)
    result["current_edition_structure_only"]=metric(zero["security_years"]-1,zero["keys"]-KEYS,denominator)
    result["versioned_acceptance"]={
        SECKEY:dict(security_year=SECKEY,version=CADENCE,keys=KEYS,source_samples=0,
                    independent_std5_samples=252,additional_structure_keys=0,
                    active_ready=record["active_ready"],old_issue=record["original_source"]["historical_issue"],
                    intake=record["intake"],evidence_kind=record["evidence_kind"])}
    result["independent_std5_versioned_sample_total"]=252
    return result


def from_formal(summary):
    snapshot=source.shared.snapshot(FORMAL)
    changes(FORMAL,snapshot,[])
    official=json.loads(snapshot["raw"][L.PROGRESS]).get(AXIS)
    if official:
        need(all(row["evidence_kind"]=="LIVE_COORDINATOR_POSTRUN" for row in official["accepted_security_years"].values()),
             "REPORT_REQUIRES_LIVE_FORMAL_EVIDENCE")
    return overlay(summary,official)


def render_notes(summary):
    versions=summary.get("versioned_acceptance")
    if not versions:
        return ""
    row=versions[SECKEY]
    effective=summary["current_edition_with_passed_numeric_coverage"]
    remaining=summary["current_edition_structure_only"]
    return (
        f"现行修订验收覆盖 {effective['security_years']:,} 个证券年、{effective['keys']:,} 键。"
        f"目前仅结构通过 {remaining['security_years']:,} 个证券年、{remaining['keys']:,} 键。"
        f"192707（2010）原定样本仍为 0，新增独立 STD5 样本 {row['independent_std5_samples']} 个，"
        f"结构键及桶年增量均为 0。[当前修订]({row['active_ready']['path']})\n\n"
        f"原版的三项 STD5 数值失败已保留，并链接至当前修订的验收记录。"
        f"[原失败]({row['old_issue']['path']})"
    )


def reporter_revision(raw):
    def replace(site,value):
        nonlocal raw
        need(raw.count(site)==1,"REPORTER_EXACT_INTEGRATION_SITE "+site)
        raw=raw.replace(site,value,1)
    initial="    tmp = REPORT / '技术265进度_当前.json.tmp'"
    adapter=(HERE/"rollup.py")
    load_adapter=("import sys as _sys\n"
        "from importlib.util import module_from_spec as _module_from_spec, spec_from_file_location as _file_spec\n"
        f"_rollup_spec = _file_spec('_tech265_versioned_acceptance', {str(adapter)!r})\n"
        "_rollup = _module_from_spec(_rollup_spec)\n"
        f"_sys.path.insert(0, {str(adapter.parent)!r})\n"
        "try:\n"
        "    _rollup_spec.loader.exec_module(_rollup)\n"
        "finally:\n"
        "    _sys.path.pop(0)\n")
    replace("import re\n","import re\n"+load_adapter)
    replace(initial,"    summary = _rollup.from_formal(summary)\n"+initial)
    replace("        for item in s['independent_supplement_issues']",
            "        for item in s['independent_supplement_issues'] if not item.get('status','').startswith('HISTORICAL_STD5_')")
    replace("{exception_note}\n","{exception_note}\n\n{_rollup.render_notes(s)}\n")
    return raw


def clone_render(snapshot, folder):
    # Use the actual reporter renderer, with all of its output paths set to a private clone.
    package=dict(__name__="tech265_reporter_fixture",__file__=str(REPORTER))
    exec(compile(reporter_revision(REPORTER.read_text()),str(REPORTER), "exec"),package)
    package.update(BASE=folder,REPORT=folder)
    target=folder/TODO.name
    if not target.exists():
        with target.open("xb") as out:
            out.write(TODO.read_bytes())
    write(folder/REPORT_JSON.name,snapshot)
    package["publish_report"](snapshot)
    return [pin(folder/name) for name in (REPORT_JSON.name,"技术265进度统计.md",TODO.name)]


def make_patch():
    raw=REPORTER.read_text()
    changed=reporter_revision(raw)
    compile(changed,str(REPORTER),"exec")
    rel=str(REPORTER.relative_to(ROOT))
    patch=HERE/"TECH265_REPORTER_INTEGRATION.patch"
    with patch.open("x") as file:
        file.writelines(unified_diff(raw.splitlines(keepends=True),changed.splitlines(keepends=True),
                  fromfile="a/"+rel,tofile="b/"+rel))
    return dict(upstream=pin(REPORTER),patch=pin(patch),transformed_sha256=sha256(changed.encode()).hexdigest())


if __name__=="__main__":
    print(encode(make_patch()).decode())
