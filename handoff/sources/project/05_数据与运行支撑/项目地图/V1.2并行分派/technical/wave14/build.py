"""Generate candidate observer and one exact frozen phase-start input proof."""
from difflib import unified_diff
from shared import *


def main():
    req,release,root,native=input_docs()
    runner,support,codec=deps()
    audit(req["calendar"]["path"])
    original=match(release["revised_lane"],V3/"engine/annual_lane.py")
    text=original.read_text()
    before=text
    for old,new in (
        ("def run(req,out,*,appointments,targets,stop_after=None,reference=None):",
         "def run(req,out,*,appointments,targets,stop_after=None,reference=None,cache_probe=None):"),
        ("                    else:\n                        rows=[]\n",
         "                    else:\n                        if cache_probe is not None and published == 0:\n"
         "                            cache_probe('first_miss', pool, folder, binding, blk[-1])\n"
         "                        rows=[]\n"),
        ("                        event(dict(event='SYNTHETIC_INTERRUPT_AFTER_COMMIT',native=native,offset=off))\n",
         "                        event(dict(event='SYNTHETIC_INTERRUPT_AFTER_COMMIT',native=native,offset=off))\n"
         "                        if cache_probe is not None:\n"
         "                            cache_probe('bounded_end', pool, folder, binding, blk[-1])\n")):
        need(text.count(old)==1,"EXACT_NATIVE_OBSERVER_SITE")
        text=text.replace(old,new,1)
    lane=HERE/"candidate_annual.py"
    compile(text,str(lane),"exec")
    with lane.open("x") as f:
        f.write(text)
    patch=HERE/"CACHE_ADMISSION_ONLY.patch"
    rel=str(original.relative_to(ROOT))
    with patch.open("x") as f:
        f.writelines(unified_diff(before.splitlines(keepends=True),text.splitlines(keepends=True),fromfile="a/"+rel,tofile="b/"+rel))
    rt=runner.context(runner.engine("baseline"))
    end=rt["days"][OFFSETS[PREFIX]+3]
    expected,packed=support.native_inputs(rt,end)
    shared=read(W12/"PREFIX_PROOF.json")
    like,= [x for x in shared["phase_requests"] if x["day"]==end]
    need(like["records"]==expected and end=="2010-03-30","ACTUAL_PHASE_PREFIX_MATCH")
    older=read(W12/"PRODUCER_CHECKPOINT.json")["active_result"]["manifest"]
    old=read(match(older))
    cache=old["payload"]
    # Old V2 payload stays closed in this read-only build. The measured seed step reads it directly.
    pins=dict(original_annual=pin(original),isolated_annual=pin(lane),patch=pin(patch),request=pin(V3/"REQUEST.json"),
              snapshot=pin(ORIGINAL/"READY.json"),frame=pin(SOURCE/"window_manifest.json"),
              expected_first_endpoint=end,expected=expected,seed=shared["phase_requests"][0]["records"],
              origin_prefix_proof=pin(W12/"PREFIX_PROOF.json"),v2_cache=older,v2_payload=cache,
              original_checker=pin(TECH/"wave9/std5_native_release_candidate_v2/engine/checker.py"),
              kernel=old["authority"]["kernel_members"])
    print(wire(write(HERE/"CONTROL.json",pins)).decode())


if __name__=="__main__":
    main()
