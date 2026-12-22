"""Generate an isolated static dispatcher candidate from the accepted source."""
from difflib import unified_diff
from pathlib import Path

from common import *

SITE="        shared=[s for s in sources if s not in qlib]\n"
ADDED="""        # At a single endpoint, both non-recursive subsets use the same 200-session input.
        if len(selected) == 1 and qlib and shared and not any(s in api.engine.seeds for s in sources):
            shared, qlib = shared + qlib, []
"""


def generate():
    req,release,root,targets,days,blocks=scoped()
    baseline=checked(req["code"]["batch"],ORIGINAL_BATCH)
    text=baseline.read_text()
    need(text.count(SITE)==1,"EXACT_ORIGINAL_FINITE_DISPATCH_SITE")
    revised=text.replace(SITE,SITE+ADDED,1)
    candidate=HERE/"candidate_batch.py"
    with candidate.open("x") as f:
        f.write(revised)
    compile(revised,str(candidate),"exec")
    patch=HERE/"FINITE_ENDPOINT_PREPARE_REUSE.patch"
    path=str(baseline.relative_to(ROOT))
    with patch.open("x") as f:
        f.writelines(unified_diff(text.splitlines(keepends=True),revised.splitlines(keepends=True),fromfile="a/"+path,tofile="b/"+path))
    active=checked(release["revised_carrier"],V3/"engine/carrier.py")
    py=active.read_text()
    base_site="BASE=Path("+repr(str(baseline))+")"
    need(py.count(base_site)==1,"EXACT_STATIC_CARRIER")
    directory=HERE/"candidate"
    directory.mkdir()
    adapter=directory/"carrier.py"
    with adapter.open("x") as f:
        f.write(py.replace(base_site,"BASE=Path("+repr(str(candidate))+")",1))
    compile(adapter.read_text(),str(adapter),"exec")
    adopted=checked(release["revised_lane"],V3/"engine/annual_lane.py")
    diag=load(DIAG)
    historic=load(WIRE_BENCH)
    measured=diag["verified_completed_12_block_runs"]
    need(len(measured)==4 and all(segment["blocks_end"]-segment["blocks_start"]==12 for segment in measured)
         and historic["decoded_keys"]==7584 and not historic["measured_end_to_end_new_production"],"REAL_PRIOR_EVIDENCE")
    ref=save(HERE/"MANIFEST.json",dict(version="PRICE265_SINGLE_ENDPOINT_FINITE_PREPARATION_REUSE_V1",
        hypothesis="For a single endpoint the two disjoint finite source calls choose the same 200-session packet. Prepare it once without altering individual factor evaluation, keys, or order.",
        original_batch=pin(baseline),patched_batch=pin(candidate),patch=pin(patch),production_carrier=pin(active),
        isolated_static_carrier=pin(adapter),annual_entry=pin(adopted),v3_request=pin(V3/"REQUEST.json"),
        v3_release=pin(V3/"RELEASE.json"),original_history=pin(DIAG),original_wire_reuse=pin(WIRE_BENCH),
        historical_segment_wall_seconds=[s["elapsed_seconds"] for s in measured],
        allowed_checkpoint=[pin(SOURCE/name) for name in ("window.parquet","window_manifest.json","BOUNDARY.json")],
        calendar=req["calendar"],reference_commits=blocks,one_native=True,benchmark_dates=days[-8:],
        original_source_changes=0,official_writes=0))
    print(raw(ref).decode())


if __name__=="__main__":
    generate()
