"""Prove fiscal continuity across a concurrent, append-only official transaction."""
from datetime import datetime
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from types import FunctionType, SimpleNamespace

HOME=Path(__file__).resolve().parent
TECH=HOME.parents[1]/"technical/wave10"
INDEX="自动财报162阶段验收索引_v1.json"
EVENTS="验收记录.jsonl"
PROGRESS="阶段进度百分比_当前.json"
NAMES=(INDEX,EVENTS,PROGRESS)
TECH_EVENT="PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTED_V1"
TECH_AXIS="PRICE265_security_year_acceptance_v1"
TECH_SCOPE="SHARADAR:192707/2010"
DAILY=HOME.parents[1]/"daily6"
DAILY_EVENT="OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"
DAILY_AXIS="OTHER39_daily6_formal_axis_current"


class UnprovedBaseline(ValueError):
    pass


def need(check, reason):
    if not check:
        raise UnprovedBaseline(reason)


def digest(data):
    return sha256(data).hexdigest()


def exact_raw(meta, raw):
    refs=meta["fiscal_transaction_files"]
    need(set(refs)==set(raw)==set(NAMES), "LEDGER_FILE_SET")
    need(refs[INDEX]==meta["fiscal_index"], "FISCAL_INDEX_REF")
    root=Path(refs[INDEX]["path"]).parent
    for name in NAMES:
        ref=refs[name]
        need(Path(ref["path"])==root/name and len(raw[name])==ref["bytes"]
             and digest(raw[name])==ref["sha256"], "LEDGER_HASH_OR_PATH_CHANGED")


def capture(meta, journal):
    """Read a coherent official snapshot. No shared writer or heavy-lock access."""
    ready=journal/"active.json"
    need(not ready.exists(), "OFFICIAL_JOURNAL_ACTIVE")
    refs=meta["fiscal_transaction_files"]
    raw={name:Path(refs[name]["path"]).read_bytes() for name in NAMES}
    exact_raw(meta,raw)
    need(not ready.exists(), "OFFICIAL_JOURNAL_ACTIVE")
    exact_raw(meta,{name:Path(refs[name]["path"]).read_bytes() for name in NAMES})
    return raw


def fiscal_progress(raw):
    progress=json.loads(raw[PROGRESS])
    return {k:v for k,v in progress.items() if k.startswith("FISCAL162_")}


def read_pinned(path, expected_sha):
    raw=path.read_bytes()
    need(path.resolve()==path and digest(raw)==expected_sha, "UNRECOGNIZED_OR_CHANGED_ORIGINAL_EVIDENCE")
    return raw


@cache
def technical_transaction(sha):
    path=TECH/"transaction.py"
    read_pinned(path,sha)
    sys.path.insert(0,str(TECH))
    try:
        spec=spec_from_file_location("_wave15_price265_original_pure_transaction",path)
        tx=module_from_spec(spec)
        spec.loader.exec_module(tx)
    finally:
        sys.path.pop(0)
    need(tx.EVENT==TECH_EVENT and tx.AXIS==TECH_AXIS and tx.SECKEY==TECH_SCOPE
         and tuple(tx.L.NAMES)==NAMES, "UNRECOGNIZED_TRANSACTION_CONTRACT")
    return tx


def replay_technical(raw, close, event, release):
    key=event["security_year"]
    record=event["record"]
    root=TECH/"moderator_live_acceptance_1608"
    transaction=technical_transaction(release["transaction_sha256"])
    live_post=root/"FORMAL_CONTROLLER_ACCEPTANCE.json"
    receipt=json.loads(read_pinned(live_post,release["acceptance_sha256"]))
    need(receipt["status"]=="PASS_TECH265_VERSIONED_SECURITY_YEAR_FORMAL" and key==TECH_SCOPE,
         "UNRECOGNIZED_PRICE265_ACCEPTANCE")
    witnesses={}
    for label,file_name in (("first","FORMAL_POST.json"),("replay","FORMAL_REPLAY.json")):
        ref=receipt[label]
        path=root/file_name
        need(Path(ref["path"])==path, "UNRECOGNIZED_PRICE265_RECEIPT_PATH")
        data=read_pinned(path,ref["sha256"])
        need(len(data)==ref["bytes"],"UNRECOGNIZED_PRICE265_RECEIPT_LENGTH")
        witnesses[label]=json.loads(data)
    first,duplicate=witnesses["first"],witnesses["replay"]
    need(first["added"]==[key] and first["official_write"] is True and duplicate["added"]==[]
         and duplicate["official_write"] is False and first["axis"]==duplicate["axis"]
         and first["axis"]["accepted_security_years"]=={key:record}
         and first["structure_keys_delta"]==first["complete_bucket_year_keys_delta"]==0,
         "PRICE265_EVIDENCE_NOT_FORMALLY_POSTED")
    # The sorted event and insertion-ordered progress encode the same original record differently.
    wire_record=json.loads(close[PROGRESS]).get(TECH_AXIS,{}).get("accepted_security_years",{}).get(key)
    need(wire_record==record, "PRICE265_PROGRESS_RECORD_MISMATCH")
    original=transaction.L
    pinned_clock=SimpleNamespace(INDEX=INDEX,EVENTS=EVENTS,PROGRESS=PROGRESS,wire=original.wire,
                                 now=lambda:event["at"])
    changes=FunctionType(transaction.changes.__code__,transaction.changes.__globals__ | {"L":pinned_clock})
    added, after=changes(None,{"raw":raw},[wire_record])
    need(added==[key], "PRICE265_ORIGINAL_TRANSACTION_ADDED_WRONG_SCOPE")
    return after,{"event":TECH_EVENT,"axis":TECH_AXIS,"scope":key,"at":event["at"],
                  "formal_receipt":receipt["first"],"technical_acceptance":release["acceptance_sha256"],
                  "original_transaction":release["transaction_sha256"]}


def checked_ref(ref, path):
    need(Path(ref["path"])==path, "UNRECOGNIZED_ORIGINAL_EVIDENCE_PATH")
    data=read_pinned(path,ref["sha256"])
    need(len(data)==ref["bytes"],"UNRECOGNIZED_ORIGINAL_EVIDENCE_LENGTH")
    return json.loads(data)


@cache
def daily_transaction(binder_sha, verify_sha):
    path=DAILY/"wave2/adopt49.py"
    verifier=DAILY/"wave1/verify.py"
    read_pinned(path,binder_sha)
    read_pinned(verifier,verify_sha)
    prior=sys.modules.get("verify")
    try:
        spec=spec_from_file_location("verify",verifier)
        verified=module_from_spec(spec)
        spec.loader.exec_module(verified)
        sys.modules["verify"]=verified
        spec=spec_from_file_location("_wave15_daily_original_pure_transaction",path)
        tx=module_from_spec(spec)
        spec.loader.exec_module(tx)
    finally:
        if prior is None:
            sys.modules.pop("verify",None)
        else:
            sys.modules["verify"]=prior
    need(tx.S.AXIS==DAILY_AXIS and tx.S.EVENT==DAILY_EVENT, "UNRECOGNIZED_DAILY_TRANSACTION_CONTRACT")
    return tx


def replay_daily(raw, _close, event, release):
    key=event["task_id"]
    path=HOME.parents[1]/release["formal_path"]
    need(path.is_relative_to(DAILY) and path.name=="MODERATOR_FORMAL_ACCEPTANCE.json", "UNRECOGNIZED_DAILY_FORMAL_PATH")
    formal=json.loads(read_pinned(path,release["acceptance_sha256"]))
    ref=event["evidence"]
    need(formal["event"]==event and formal["candidate"]==ref and formal["added"]==[key]
         and formal["repeat_added"]==[] and formal["other_axes_and_fiscal_index_unchanged"],
         "DAILY_EVIDENCE_NOT_FORMALLY_POSTED")
    candidate=Path(ref["path"])
    need(candidate.parent==path.parent, "UNRECOGNIZED_DAILY_CANDIDATE_PATH")
    approved=checked_ref(ref,candidate)
    need(approved["task_id"]==key and approved["keys"]==event["keys"]
         and approved["samples"]==event["samples"]==72 and approved["provenance_route"]==event["provenance_route"]
         and approved["calculate_only"] and approved["effects"] is False, "DAILY_CANDIDATE_SCOPE")
    waits=[checked_ref(ex,Path(ex["path"])) for ex in approved["native_exits"]]
    need([row["phase"] for row in waits]==["compute","check"]
         and all(w["native_exit"]==w["supervisor_exit"]==0 for w in waits), "DAILY_NATIVE_EXIT")
    tx=daily_transaction(release["transaction_sha256"],release["verifier_sha256"])
    journal=technical_transaction(release["journal_reference_transaction_sha256"]).L
    matrix=tx.S.FROZEN/"ALL_SCOPE_READY.json"
    read_pinned(matrix,release["frozen_matrix_sha256"])
    clock=SimpleNamespace(INDEX=INDEX,EVENTS=EVENTS,PROGRESS=PROGRESS,wire=journal.wire,now=lambda:event["at"])
    original=tx.changes_for
    scoped=FunctionType(original.__code__,original.__globals__ | {"TASK":key,"KEYS":event["keys"],
        "SAMPLES":event["samples"],"ROUTE":event["provenance_route"],"CANDIDATE":candidate})
    added, after=scoped(clock,ref)(None,{"raw":raw},[ref])
    need(added==[key] and json.loads(after[PROGRESS])[DAILY_AXIS]==formal["progress"],
         "DAILY_ORIGINAL_TRANSACTION_SCOPE_OR_PROGRESS")
    return after,{"event":DAILY_EVENT,"axis":DAILY_AXIS,"scope":key,"at":event["at"],
                  "formal_receipt":release["acceptance_sha256"],"original_transaction":release["transaction_sha256"]}


def prove(admission, closing, before, after, *, releases, started, ended):
    """Require byte equality with an ordered replay of every admitted append."""
    nonfiles="fiscal_transaction_files"
    need({k:v for k,v in admission.items() if k!=nonfiles}=={k:v for k,v in closing.items() if k!=nonfiles},
         "FISCAL_READBACK_CHANGED")
    exact_raw(admission,before)
    exact_raw(closing,after)
    need(before[INDEX]==after[INDEX], "FISCAL_INDEX_CHANGED")
    need(fiscal_progress(before)==fiscal_progress(after), "FISCAL_PROGRESS_CHANGED")
    prefix=before[EVENTS]
    need((not prefix or prefix.endswith(b"\n")) and after[EVENTS].startswith(prefix), "OFFICIAL_EVENT_PREFIX_CHANGED")
    suffix=after[EVENTS][len(prefix):]
    need(not suffix or suffix.endswith(b"\n"), "PARTIAL_OFFICIAL_EVENT_APPEND")
    state=before
    receipts=[]
    last=datetime.fromisoformat(started)
    stop=datetime.fromisoformat(ended)
    need(last<=stop,"INVERTED_PUBLICATION_WINDOW")
    for line in suffix.splitlines(keepends=True):
        event=json.loads(line)
        kind=event.get("event")
        routes={TECH_EVENT:("security_year",replay_technical),DAILY_EVENT:("task_id",replay_daily)}
        need(kind in routes, "UNREGISTERED_OFFICIAL_EVENT")
        key_field,replay=routes[kind]
        allowed=releases.get(kind,{})
        need(event.get(key_field) in allowed, "UNRECOGNIZED_OR_CHANGED_ORIGINAL_EVIDENCE")
        seen=datetime.fromisoformat(event["at"])
        need(last<=seen<=stop, "OFFICIAL_EVENT_OUTSIDE_ATTEMPT")
        last=seen
        new, source=replay(state,after,event,allowed[event[key_field]])
        need(new[EVENTS]==state[EVENTS]+line and new[INDEX]==before[INDEX]
             and fiscal_progress(new)==fiscal_progress(before), "ORIGINAL_APPEND_NOT_EXACT")
        state=new
        receipts.append(source)
    need(state==after, "UNEXPLAINED_OFFICIAL_FILE_CHANGE")
    return {"status":"PASS_EXACT_FISCAL_BASELINE_WITH_PROVED_OFFICIAL_APPEND",
            "admission":admission[nonfiles],"closing":closing[nonfiles],"fiscal_index":admission["fiscal_index"],
            "fiscal_progress_equal":True,"fiscal_readback_equal":True,"event_prefix_equal":True,
            "accepted_transactions":receipts}
