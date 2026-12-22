"""Validate immutable original daily03/month36 planning and actual custody metadata."""
import json
from pathlib import Path
import stat
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from contract import LANES, PAIR, REAL_LOCK, lock_stat, need, pin, read_pin
from fiscal_gate import PREVIOUS, PREVIOUS_SHA, Pending, custody, no_shared_access

INPUTS = LANES/"monthly/after_day905_month663_original_queue_readback"
HANDOFF = INPUTS/"HANDOFF.json"
DIGEST = "6ea253f3f642fd7815a3e69e82ee8735a616de451ac64e2da523fd82ef70faea"


def exact(p,expected):
    need(pin(p)==expected,"EXACT_DAY03_MONTH36_ORIGINAL_METADATA_REF_DRIFT:"+str(p))
    return read_pin(expected)


def frozen():
    handoff = pin(HANDOFF)
    doc = read_pin(handoff)
    need(handoff["sha256"]==DIGEST and doc["status"]=="EXACT_NEXT_DAILY03_MONTH36_READ_ONLY_PREFLIGHT_BOTH_PASSED"
         and doc["pair"]==PAIR and doc["official_before"]==[905,663]
         and doc["candidate_keys"]==[62856,27999] and doc["candidate_fixed_samples"]==[72,1464]
         and doc["day_prepared_frames"]==1497 and doc["scoped_inputs"]=={"day_count":31,"month_count":20}
         and doc["production_lock_opened"] is doc["production_started"] is doc["formal_written"] is False,
         "EXACT_FIXED_DAY03_MONTH36_PREFLIGHT_HANDOFF_REQUIRED")
    pins = doc["actual_preflights"]
    day = exact(INPUTS/"DAILY_PREFLIGHT.json",pins["daily"])
    month = exact(INPUTS/"MONTH_PREFLIGHT.json",pins["monthly"])
    frozen_day = day["frozen"]
    month_control = read_pin(month["control"])
    month_year = read_pin(month_control["month"]["year_readset"])
    queue = exact(INPUTS/"QUEUE_SCAN.json",doc["queue"])
    need((day["scope"],month["scope"])==tuple(PAIR)
         and day["status"]=="PASS_ORIGINAL_DAILY_EXACT_READ_ONLY"
         and month["status"]=="PASS_ORIGINAL_MONTH_PLAN_AND_EXACT_ANNUAL_ADMISSION"
         and (frozen_day["keys"],frozen_day["samples"],frozen_day["frame_count"])==(62856,72,1497)
         and (month_control["month"]["scope"],month_control["month"]["keys"],month_control["month"]["samples"])==(PAIR[1],27999,1464)
         and day["queue"]==month["queue"]==doc["queue"] and queue["daily"]["first_unposted"]==PAIR[0]
         and queue["daily"]["original_first_ordinal"]==200 and queue["monthly"]["unowned_in_frozen_order"][0]==PAIR[1]
         and month["admission"]["body_open_count"]==0 and day["input_permission_passed"] is True
         and not month["owner_evidence"]["old_paths"] and not month["owner_evidence"]["wave_scope_directories"]
         and not Path(day["ownership"]["absent_historical_owner"]).exists(),
         "ORIGINAL_A_B_PLANS_QUEUE_AND_UNOWNED_SCOPES_REQUIRED")
    daily_names = {r["path"]:r for r in frozen_day["input_refs"]}
    month_names = {r["path"]:r for k in ("prepared_payloads","public_references","B_payloads") for r in month_year[k]}
    calendar = doc["shared_input"]
    need(len(daily_names)==31 and len(month_names)==20 and daily_names.keys() & month_names.keys()=={calendar["path"]}
         and daily_names[calendar["path"]]==month_names[calendar["path"]]==calendar
         and calendar["sha256"]=="da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14",
         "EXACT_PUBLIC_XNAS_ONLY_INPUT_INTERSECTION_REQUIRED")
    for ref in (daily_names|month_names).values():
        path=Path(ref["path"])
        identity=path.lstat()
        need(path.resolve()==path and stat.S_ISREG(identity.st_mode) and identity.st_size==ref["bytes"],
             "ORIGINAL_LICENSED_INPUT_PATH_OR_SIZE_DRIFT:"+str(path))
    previous=pin(PREVIOUS)
    need(previous["sha256"]==PREVIOUS_SHA, "EXACT_PRIOR_DAILY905_MONTH663_FORMAL_REQUIRED")
    return {"handoff":handoff,"plans":pins,"prior_pair":previous,"shared_lock":lock_stat(REAL_LOCK),
            "daily_unposted_ordinal":200,"keys":[62856,27999],"samples":[72,1464],"public_shared_input":calendar}


if __name__=="__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    no_shared_access()
    try:
        value=frozen()
        try:
            custody_result=custody()
        except Pending as quiet:
            value|={"status":"EXACT_FROZEN_DAY03_MONTH36_WAITING_FOR_REAL_CROSS_CUSTODY","reason":str(quiet)}
            code=75
        else:
            value|={"status":"EXACT_FROZEN_DAY03_MONTH36_ORIGINAL_CHAIN_PRESENT","custody":custody_result}
            code=0
    except (ValueError,KeyError,OSError,TypeError) as error:
        value,code={"status":"REFUSED_READ_ONLY_PRESERVE","reason":str(error)},2
    print(json.dumps(value,ensure_ascii=False,indent=2))
    raise SystemExit(code)
