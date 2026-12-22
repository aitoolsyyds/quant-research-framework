"""Use the original compact checker and independent formula replay on the candidate tree."""
import ast
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

from native_replay import MANIFEST, ORIGINAL_NATIVE, PRIOR, REPLAY, VERSION, WORK, boundary, original_closed,p, runtime
from compact_reconstruction import SHADOW, SHADOW_NATIVE, RESULT as COMPACT_RESULT

VERIFY = WORK/"independent_formula"
RESULT = WORK/"RESULT.json"


def actual_compact_check(rt, summary):
    file = Path(rt.entry.__file__)
    source = file.read_text()
    function,=(node for node in ast.parse(source).body if isinstance(node,ast.FunctionDef) and node.name=="check_product")
    code=ast.get_source_segment(source,function)
    sample_axis="    wanted=16 if len(targets)==1 else 56"
    assert code.count(sample_axis)==1
    compiled=code.replace(sample_axis,"    wanted=EXPECTED_NATIVE_ORIGINAL_SAMPLE_COUNT")
    scope=dict(vars(rt.entry),Book=rt.book,EXPECTED_NATIVE_ORIGINAL_SAMPLE_COUNT=0)
    exec(compile(compiled,str(file)+":exact_candidate_0_prespecified","exec"),scope)

    private=[summary["shadow_root"],summary["shadow_native"],p.prior.pin(SHADOW/"SCOPE.json")]
    private.extend(row["commit"] for row in summary["blocks"])
    exact={Path(ref["path"]):ref for ref in private}
    before=rt.base.consume

    def consume(ref, limit):
        path=Path(ref["path"])
        if not path.is_relative_to(SHADOW):
            return before(ref,limit)
        assert path.resolve(strict=True)==path and exact[path]==ref and 0<=ref["bytes"]<=limit
        raw=path.read_bytes()
        assert rt.base.pin(path,raw)==ref
        return raw

    stc_path=p.prior.PIPE/"validation/price265_2010_44/stc_supplement/stc_reference.py"
    spec=spec_from_file_location("_shadow_original_stc_checker",stc_path)
    stc=module_from_spec(spec)
    spec.loader.exec_module(stc)
    rt.base.consume=consume
    try:
        req=rt.req|dict(input_manifest_sha256=summary["candidate_binding"]["input"])
        result=scope["check_product"](rt.base,req,rt.spec,rt.oracle,rt.oracle["stc_expected_rows"],stc,rt.targets,SHADOW)
    finally:
        rt.base.consume=before
    assert result==dict(structure=dict(mode="full",checked=79632,expected=79632,differences=0),
                        numeric=dict(mode="prespecified_sample",checked=0,expected=0,differences=0))
    return dict(result=result,source=p.prior.pin(file),stc_source=p.prior.pin(stc_path),
                accepted_shadow_metadata_count=len(exact),algorithm_changes=0,
                adapter="Wave9 original zero-sample axis. Candidate metadata allowed only by exact path, size and digest under the private output.")


def actual_independent_replay():
    diagnostic_source=p.WORK/"handoff_recheck/arithmetic_diagnostics.py"
    spec=spec_from_file_location("_shadow_source_diagnostics",diagnostic_source)
    diagnostic=module_from_spec(spec)
    spec.loader.exec_module(diagnostic)
    pre=candidate_facts_inventory()
    candle,rolling=diagnostic.load_methods()
    source_ref=p.prior.read(p.RUN/"READBACK.json")["source_frame"]
    calendar_ref=p.prior.read(p.RUN/"PREFLIGHT.json")["calendar"]
    VERIFY.mkdir()

    def checked(ref):
        path=Path(ref["path"])
        assert path.is_relative_to(SHADOW_NATIVE) and pre.get(path)==ref or ref in (source_ref,calendar_ref)
        assert path.resolve(strict=True)==path and p.prior.pin(path)==ref
        return path

    candle.SOURCE=rolling.SOURCE=SHADOW_NATIVE
    candle.OUTPUT=rolling.OUTPUT=VERIFY
    candle.checked=rolling.checked=checked
    candle.main()
    rolling.main()
    outcome=[]
    for filename,count,diff in (("VERIFICATION.json","checked_keys","difference_count"),
                                ("ROLLING_VERIFICATION.json","count","mismatch_count")):
        path=VERIFY/filename
        data=p.prior.read(path)
        assert data[diff]==0 and data["status"]=="PASS_INDEPENDENT_SUPPLEMENT"
        outcome.append(dict(receipt=p.prior.pin(path),count=data[count],differences=data[diff],
                            max_absolute_error=max(data["max_absolute_error_by_factor"].values())))
    assert [row["count"] for row in outcome]==[2268,3024]
    return outcome


def candidate_facts_inventory():
    reconstruction=p.prior.read(COMPACT_RESULT)
    allowed={}
    for row in reconstruction["blocks"]:
        ref=row["commit"]
        path=Path(ref["path"])
        assert path.is_relative_to(SHADOW_NATIVE) and p.prior.pin(path)==ref
        allowed[path]=ref
        commit=p.prior.read(path)
        for table in ("facts","contract"):
            field=commit["tables"][table]
            path=Path(field["path"])
            assert path.is_relative_to(SHADOW_NATIVE)
            allowed[path]=field
    return allowed


def release_boundaries(rt):
    component=Path(p.prior.read(MANIFEST)["original_c39"]["path"])
    num=component.parent.parent
    files=(
        (component.parent/"delivery_manifest.json","New C39 module path and SHA require a fresh C39 manifest"),
        (num/"A_PRICE265跨日期人工供给_v62/scoped.py","A62 selects C39, loads it through the public manifest, and validates the frozen route"),
        (num/"B_PRICE265真实拼接修复_v56/price_native.py","B56 binds the A62 source and manifest digest, so a different namespace or hash needs its own pinned bridge"),
        (Path(rt.core.__file__),"Frozen endpoint adapter pins and loads B56 before any price reads"),
        (Path(rt.batch.__file__),"PRICE265 batch pins the numerical plan and core"),
        (p.RUN/"PRODUCTION_RELEASE.json","Current root release remains immutable, and a future release binds the new chain and exact scope"),
    )
    return [dict(source=p.prior.pin(path),revision_requirement=reason) for path,reason in files]


def verify():
    original,failures=original_closed()
    boundary()
    rt=runtime()
    summary=p.prior.read(COMPACT_RESULT)
    assert summary["status"]=="COMPLETE_ISOLATED_COMPACT_SHADOW_ONLY"
    assert summary["canonical_rows_checked"]==79632 and len(summary["value_changes"])==3
    compact=actual_compact_check(rt,summary)
    arithmetic=actual_independent_replay()
    result=dict(status="VERIFIED_ISOLATED_VERSION_CANDIDATE_ORIGINAL_ISSUES_PRESERVED",version=VERSION,
                native=p.NATIVE,scope=p.prior.SCOPE_ID,at=p.wave.now(),version_manifest=p.prior.pin(MANIFEST),
                actual_native_replay=p.prior.pin(REPLAY),compact_reconstruction=p.prior.pin(COMPACT_RESULT),
                original_structural_and_sample_checker=compact,independent_numeric_replay=arithmetic,
                original_failure=dict(status=original["status"],count=failures["mismatch_count"],
                                      evidence=p.prior.pin(PRIOR/"arithmetic/ROLLING_VERIFICATION.json")),
                binding_sha256=summary["candidate_binding"]["input"],
                value_changes=summary["value_changes"],original_tolerance=rt.oracle["tolerance"],
                source_version_switch=dict(chain=release_boundaries(rt),registration_staged=False,
                    steps=["Create new immutable C39 path/manifest and versioned A62/B56/C127/batch source pins and scheduler request identity",
                           "Keep original frozen sources, old manifests and old outputs addressable",
                           "Run the supported authority/request, producer/supervisor and independent checker path with the new release in an authorized isolated slot",
                           "Use matching-version actual receipts for any later adoption; keep original three differences in history"]),
                unverified=["Registered native scheduler and first production run of the new version",
                            "Numerical replay of other PRICE265 components except MA control",
                            "Other securities, bucket-years and the full historical axis",
                            "Independently proven first publication/availability timestamps"],
                new_formal_keys=0,official_ledger_writes=0,shared_lock_attempts=0,production_invocations=0,api_used=False,
                executed=list(sys.orig_argv))
    p.prior.write(RESULT,result)
    print(json.dumps(dict(status=result["status"],result=p.prior.pin(RESULT),candidate_arithmetic=sum(x["count"] for x in arithmetic),
                          original_differences=result["original_failure"]["count"]),ensure_ascii=False))


if __name__ == "__main__":
    verify()
