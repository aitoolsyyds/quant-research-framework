"""Adapter guards and independent readable expectations around the mathematical core."""
from copy import deepcopy
import json
import os
from common import HERE, MIB, doc
from calculate import calculate
from supply import PreparedMonth, frozen_operators, price_cell, volume_cell


def main():
    _, base = doc(HERE/"synthetic_inputs/base.json", 8*MIB)
    _, _, reducer = frozen_operators()
    native = "ARTIFICIAL:09"
    mid = base["calendar"][-1]
    period = mid["month"]
    cases = []

    def check(name, ok):
        assert ok, name
        cases.append(name)

    def rejected(name, fn, why):
        try:
            fn()
        except ValueError as error:
            check(name, str(error) == why)
        else:
            raise AssertionError(name)

    observed = dict(date=mid["sessions"][-1], value=22.0, model_at=mid["input_ready_at"],
                    issue_mask=0, source_locator="ARTIFICIAL:ordinal")
    as_price = lambda x, ok: price_cell(native,period,mid,x,complete=ok,coverage_locator="ARTIFICIAL:census")
    check("known_terminal_absence", as_price(None,True)["state"] == "SOURCE_NULL")
    check("unknown_terminal_coverage", as_price(None,False)["state"] == "HELD")
    check("zero_closeadj_invalid", as_price(dict(observed,value=0.0),True)["state"] == "KNOWN_DOMAIN_INVALID")
    check("price_mask800", as_price(dict(observed,issue_mask=32),True)["state"] == "KNOWN_DOMAIN_INVALID")
    rejected("reject_last_observed_substitute",lambda:as_price(dict(observed,date=mid["sessions"][0]),True),
             "EXACT_TERMINAL_SESSION")
    volume = [{"date":d,"volume":0,"assumed_available_at":mid["input_ready_at"],
               "available_at":None,"published_at":None,"source_row_id":f"ARTIFICIAL:volume:{d}",
               "field_issue_mask":0} for d in mid["sessions"]]
    as_volume = lambda rows, complete: volume_cell(
        reducer.strict_volume,native,period,mid,rows,complete=complete,
        coverage_locator="ARTIFICIAL:census",cutoff=base["schedule"]["signal_model_at"])
    c = as_volume(volume,True)
    check("source_zero_split_volume", c["state"]=="VALID" and c["value"]==0.0 and len(c["leaves"])==2)
    check("known_empty_split_volume", as_volume([],True)["reason"]=="NO_SOURCE_OBSERVATIONS")
    check("unknown_empty_split_volume", as_volume([],False)["state"]=="HELD")
    check("split_volume_mask784", as_volume([dict(r,field_issue_mask=16) for r in volume],True)["state"]=="SOURCE_NULL")
    check("modeled_volume_clock_late",as_volume(
        [dict(r,assumed_available_at="2010-02-02T21:00:00+00:00") for r in volume],True)["state"]=="HELD")
    rejected("actual_clock_not_substitute",lambda:as_volume(
        [dict(r,available_at=mid["input_ready_at"]) for r in volume],True),
        "VOLUME_ACTUAL_PUBLICATION_OR_AVAILABILITY_MUST_STAY_NULL")
    duplicate=deepcopy(base)
    duplicate["cells"].append(duplicate["cells"][0])
    rejected("no_duplicate_cells",lambda:PreparedMonth(duplicate),"MONTH_CELL_CAP")
    wrong_unit=deepcopy(base)
    wrong_unit["cells"][0]["unit"]="USD_EVENT_DATE_SHARE"
    rejected("no_nominal_substitution",lambda:PreparedMonth(wrong_unit),"MONTH_FIELD_UNIT")
    wrong_origin=dict(base, origin="REAL_PREPARED")
    rejected("no_relabel_artificial_as_real",lambda:PreparedMonth(wrong_origin),"SNAPSHOT_CALENDAR_ORIGIN")
    missing_month=deepcopy(base)
    missing_month["calendar"].pop(8)
    rejected("no_compressed_calendar",lambda:PreparedMonth(missing_month),"EXACT_38_MONTH_CALENDAR_WINDOW")
    incomplete=deepcopy(base)
    incomplete["reference"]["complete"]=False
    got=calculate(incomplete)
    check("incomplete_reference_all_held",all(row["status"]=="HELD" for row in got["rows"]))
    got_all=calculate(base)
    subset=deepcopy(base)
    subset["schedule"]["output_ids"]=[native]
    subset["counts"]=[row for row in subset["counts"] if row["native"]==native]
    got_subset=calculate(subset)
    check("output_subset_does_not_shrink_reference",got_subset["nodes"]==got_all["nodes"] and
          got_subset["rows"]==[row for row in got_all["rows"] if row["security_id"]==native])
    late_count=deepcopy(subset)
    late_count["counts"][0]["model_at"]="2010-02-02T21:00:00+00:00"
    v=calculate(late_count)
    check("late_count_held_momvol_only",v["rows"][0]==got_subset["rows"][0] and
          v["rows"][1]["reasons"]==["OBSERVED_MONTH_COUNT_OUTSIDE_OWN_NODE_CLOCK"])
    print(json.dumps(dict(pid=os.getpid(),passed=cases,numeric_real_body_opens=0)))


if __name__=="__main__":
    main()
