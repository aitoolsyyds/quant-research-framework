"""Cold original B checker over a separately assembled, frozen 63-block view."""
from collections import Counter
from importlib.util import module_from_spec,spec_from_file_location
from time import perf_counter
from resource import RUSAGE_SELF,getrusage
from shared import *


def main():
    req,rel,root,native=input_docs()
    control=read(TECH/"wave14/CONTROL.json")
    hot=read(HERE/"HOT.json")
    phase_wait=read(HERE/"runs/hot_phase.json")
    need(hot["status"]=="PASS" and hot["pid"]==phase_wait["pid"] and phase_wait["exit"]==0
         and len(hot["new_blocks"])==NEXT,"EXACT_WARM_PHASE_ASSEMBLY_AND_ACTUAL_EXIT")
    candidate=HERE/"native_hot"
    tail={Path(ref["path"]) for r in native["blocks"][60:] for ref in read(match(r))["tables"].values()}
    audit(req["calendar"]["path"],extra_body=tail)
    def forbid_cache(event,args):
        if event=="open" and isinstance(args[0],(str,bytes,os.PathLike)):
            need(not Path(os.fsdecode(args[0])).resolve().is_relative_to(HERE/"cache_hot"),
                 "B_CHECKER_CANNOT_OPEN_CANDIDATE_CACHE")
    sys.addaudithook(forbid_cache)
    lane,_,_=deps()
    annual,carrier,bound,_,_,days,_=lane.engine("baseline")
    need(bound==req,"EXACT_UNCHANGED_B_REQUEST")
    original_checker=match(control["original_checker"])
    checker_spec=spec_from_file_location("_wave14_original_b_checker",original_checker)
    checker=module_from_spec(checker_spec)
    checker_spec.loader.exec_module(checker)
    work=HERE/"b_check_view"
    folder=work/str(ID)
    folder.mkdir(parents=True)
    coordinate=folder/"coordinate_window.parquet"
    copied(candidate/str(ID)/"coordinate_window.parquet",coordinate)
    coordinates=pin(coordinate)
    scope=write(work/"SCOPE.json",root["binding"])
    refs=[]
    status=Counter()
    for i,off in enumerate(OFFSETS):
        previous=(candidate/str(ID)/f"block_{off:03}"/"COMMIT.json" if i<60 else match(native["blocks"][i]))
        cm=read(previous)
        expected=read(match(native["blocks"][i]))
        need(cm["canonical"]==expected["canonical"] and cm["states"]==expected["states"]
             and cm["binding"]==root["binding"],"B_VIEW_EXACT_SOURCE_COMMIT")
        block=folder/f"block_{off:03}"
        block.mkdir()
        tables={}
        for name,ref in cm["tables"].items():
            p=match(ref,previous.parent/(name+".parquet"))
            dest=block/p.name
            copied(p,dest)
            tables[name]=pin(dest)
            need(tables[name]["sha256"]==expected["tables"][name]["sha256"],"B_VIEW_PARQUET_PIN")
        refs.append(write(block/"COMMIT.json",cm|dict(tables=tables,window=coordinates)))
        status.update(cm["states"])
    need(dict(status)==root["states"] and sum(status.values())==79632,"EXACT_NATIVE_READY_VIEW")
    native_ref=write(folder/"READY.json",native|dict(blocks=refs))
    ready=write(work/"READY.json",root|dict(natives=[native_ref]))
    # Original B checker stays unchanged. The resolver admits its exact private control files.
    permitted={ref["path"]:ref for ref in (scope,native_ref,ready,*refs)}
    class ReadOnlyClone:
        runtime=staticmethod(carrier.runtime)
        consume=staticmethod(carrier.consume)
        pin=staticmethod(carrier.pin)
        @staticmethod
        def obj(ref):
            need(ref==permitted.get(ref["path"]),"B_CLONE_REQUIRES_EXACT_METADATA_PIN")
            return read(match(ref))
    old=TECH/"wave9/2010_03_192707"
    oracle=read(old/"EXPECTED_READY.json")
    spec=read(old/"PRESPECIFIED_READY.json")
    path=(ROOT/"因子研究与量化选股/本地自动流水线_2026-12-03/validation/price265_2010_44/stc_supplement/stc_reference.py")
    module=spec_from_file_location("_b_scope_original_stc",path)
    stc=module_from_spec(module)
    module.loader.exec_module(stc)
    before=tree_pins(work)
    t=perf_counter()
    counts=checker.check_product(ReadOnlyClone(),req,spec,oracle,oracle["stc_expected_rows"],stc,{ID:days},work)
    after=tree_pins(work)
    need(counts["structure"]==dict(mode="full",checked=79632,expected=79632,differences=0)
         and counts["numeric"]==dict(mode="prespecified_sample",checked=0,expected=0,differences=0)
         and before==after,"B_COLD_READBACK_UNCHANGED")
    print(wire(write(HERE/"B_READONLY_RESULT.json",dict(status="PASS_ORIGINAL_B_CHECKER",checker=control["original_checker"],
         pid=os.getpid(),checker_wall_s=perf_counter()-t,peak_rss=getrusage(RUSAGE_SELF).ru_maxrss,fields=counts,readiness=ready,
         counts_produced_with_real_cache_blocks=12,baseline_source_blocks=51,no_recompute=True,
         candidate_cache_reads=0,readonly_clone_files_unchanged=True,official_write_count=0))).decode())


if __name__=="__main__":
    main()
