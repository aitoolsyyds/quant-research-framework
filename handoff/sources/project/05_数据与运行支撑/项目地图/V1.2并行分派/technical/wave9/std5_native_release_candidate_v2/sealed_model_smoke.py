"""Call only the four selected STD rows from sealed context through the static V2 closure."""
from datetime import date
import math
from pathlib import Path
import sys
from types import SimpleNamespace

from common import *
from entry import SLICE_EXPECTED, engines, request, schedule


def main():
    data,release=request(REQUEST,pin(REQUEST)["sha256"],str(NATIVE),OUTPUTS/"native_slice")
    base,annual,_=engines()
    batch,_,rt,_=base.runtime(data)
    core,_,api,bridge,checkpoint,_=rt
    expected=read(SLICE_EXPECTED)
    source=match(expected["source"])
    original=OLD/"runs"/str(NATIVE)
    native=original/str(NATIVE)
    need(source==native/"source_frame/window.parquet","EXACT_SEALED_FRAME")
    binding=read(original/"SCOPE.json")
    source_end=read(OLD/"TARGETS.json")["targets"][str(NATIVE)][-1]
    raw,_=checkpoint.load(source.parent,binding|{"native":NATIVE,"end":source_end})
    pipe=base.obj(data["native_index"])
    first,last=pipe["accepted_range"]
    calendar=[row for row in core.as_sessions(base.consume(data["calendar"],2<<20))
              if first<=row["date"]<=last and row["date"]<=source_end]
    observed,opening=bridge.cache_rows(raw[NATIVE],NATIVE,(calendar[0]["date"],source_end),api,origin=api.origin)
    saved=read(source.parent/"BOUNDARY.json")
    frame=annual.PRODUCER.D74Boundary(**saved["boundary"])
    need(frame.verified_frame_set_sha256==annual.PRODUCER.digest(saved["windows"]) and frame.native_id==NATIVE,
         "EXACT_SEALED_FRAME_BOUNDARY")
    provenance=dict(origin=api.origin,snapshot=data["snapshot"],calendar_id=api.origin_prefix+"CAL_"+data["calendar"]["sha256"],
                    open_projection_sha=data["native_index"]["sha256"],base_supply_sha=data["input_manifest_sha256"])
    apps,_=schedule()
    lookup={r["observation_session"]:r for r in apps}
    wanted={item["key"][0]:item["value"] for item in expected["rows"]}
    rows=[]
    for day in DATES:
        _,slots,quoted,opened=annual.PRODUCER.clip(frame,calendar,observed,opening,saved["windows"],day)
        prefix=batch.NativePrefix(rt,NATIVE,slots,quoted,opened,provenance)
        row,=prefix.rows([lookup[day]],[day],["QLIB::STD"])
        need(row["status"]=="FINITE" and row["actual_available_at"] is row["actual_published_at"] is None
             and row["source_id"]==row["component_id"]=="QLIB::STD" and len(row["dependency_locators"])==5,
             "V2_STD_EXACT_OUTPUT_CONTRACT")
        need(math.isclose(row["raw"],wanted[day],abs_tol=1e-12,rel_tol=1e-12),"V2_STD_REAL_SEALED_DIFF")
        rows.append(dict(day=day,actual=row["raw"],expected=wanted[day],state=row["status"],
                         source_id=row["source_id"],component=row["component_id"],dependencies=len(row["dependency_locators"]),
                         modeled_score=row["signal_available_at"],latest_modeled_source=row["latest_input_available_at"],
                         actual_available_at=row["actual_available_at"]))
    component=pin(Path(api.engine.finite.__file__))
    need(component==release["models"]["c39"],"ACTUAL_STATIC_C39_VERSION")
    result=write(HERE/"SEALED_MODEL_SMOKE.json",dict(status="FOUR_STD_VALUES_MATCH_VIA_NATIVE_MODEL_LOADED_FROM_STATIC_RELEASE",
              command=list(sys.orig_argv),source=expected["source"],component=component,rows=rows,
              frozen_calculation_tolerance=data["original_tolerance"],full_native_slice_produced=False,
              production_supervisor_invoked=False,lock_attempted=False,official_keys_added=0))
    print(raw_bytes(result).decode())


if __name__=="__main__":
    main()
