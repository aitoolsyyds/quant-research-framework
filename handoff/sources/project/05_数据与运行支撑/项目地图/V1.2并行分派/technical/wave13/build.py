"""Derive a private native lane with lifecycle observers only."""
from difflib import unified_diff
from shared import *


def main():
    req=read(V3/"REQUEST.json")
    refs=read(match(req["release"],V3/"RELEASE.json"))
    source=match(refs["revised_lane"],V3/"engine/annual_lane.py")
    old=source.read_text()
    revised=old
    for needle,after in (
        ("def run(req,out,*,appointments,targets,stop_after=None,reference=None):",
         "def run(req,out,*,appointments,targets,stop_after=None,reference=None,observe=None):"),
        ("            with MATCH.candidate.using_reuse(api,scope) as pool:\n",
         "            with MATCH.candidate.using_reuse(api,scope) as pool:\n"
         "                if observe is not None:\n"
         "                    observe('opened', pool, api, cal, obs, opening, windows, boundary, provenance, order[len(existing)])\n"),
        ("                        event(dict(event='SYNTHETIC_INTERRUPT_AFTER_COMMIT',native=native,offset=off))\n",
         "                        event(dict(event='SYNTHETIC_INTERRUPT_AFTER_COMMIT',native=native,offset=off))\n"
         "                        if observe is not None:\n"
         "                            observe('committed', pool, api, cal, obs, opening, windows, boundary, provenance, off)\n")):
        need(revised.count(needle)==1,"EXACT_STATIC_OBSERVER_SITE")
        revised=revised.replace(needle,after,1)
    destination=HERE/"native_lane.py"
    compile(revised,str(destination),"exec")
    with destination.open("x") as f:
        f.write(revised)
    patch=HERE/"PRIVATE_NATIVE_OBSERVER.patch"
    rel=str(source.relative_to(ROOT))
    with patch.open("x") as f:
        f.writelines(unified_diff(old.splitlines(keepends=True),revised.splitlines(keepends=True),fromfile="a/"+rel,tofile="b/"+rel))
    samples=[pin(ORIGINAL/f"block_{off}"/"COMMIT.json") for off in OFFSETS]
    truth=read(V3/"outputs/native_year/192707/READY.json")
    need(truth["blocks"][:3]==samples,"OLD_READY_AND_COMMIT_IDENTITY")
    inputs=dict(source=refs["frozen_frame"],calendar=req["calendar"],annual=pin(source),
                wrapper=pin(destination),patch=pin(patch),request=pin(V3/"REQUEST.json"),
                official_3_block_commits=samples,older_committed_cache=read(W12/"PRODUCER_CHECKPOINT.json")["active_result"]["manifest"],
                older_cache_verdict=pin(W12/"RESULT.json"),
                previous_single_endpoint_cold_wall=read(W12/"RESULT.json")["direct_timing"]["corrupt_rejected_cold_wall_s"])
    print(wire(write(HERE/"CONTROL.json",inputs)).decode())


if __name__=="__main__":
    main()
