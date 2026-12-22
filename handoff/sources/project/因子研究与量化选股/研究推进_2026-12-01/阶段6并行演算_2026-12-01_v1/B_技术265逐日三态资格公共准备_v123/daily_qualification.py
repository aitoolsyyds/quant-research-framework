"""Attach approved XNAS next-close observation clocks to original v2.1 date states."""
from collections import Counter
import csv
from datetime import timedelta
from hashlib import sha256
import gzip
import io
import json
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
D65=NUM/'D_资格节点边界与压缩预算修复_v65'
C86=NUM/'C_D67资格与月量消费修复_v86'

def need(value,reason):
    if not value:
        raise ValueError(reason)

def load_frozen(root,name,manifest_sha,module_name):
    raw=(root/'delivery_manifest.json').read_bytes()
    need(sha256(raw).hexdigest()==manifest_sha,'FROZEN_MANIFEST')
    manifest=json.loads(raw)
    ref=(manifest.get('members') or manifest['files'])[name]
    path=root/name
    code=path.read_bytes()
    need(str(path)==ref.get('path',str(path)) and len(code)==ref['bytes'] and sha256(code).hexdigest()==ref['sha256'],'FROZEN_SOURCE_CODE')
    mod=ModuleType(module_name)
    mod.__file__=str(path)
    sys.modules[module_name]=mod
    exec(compile(code,str(path),'exec'),vars(mod))
    return mod

def original_rules():
    return load_frozen(D65,'qualification.py','846c5c8a9a5a92081f8668dfa7b19d8c624c1b0eab7cd67cab53af2226f5043b','_b123_D65')

def consumer():
    return load_frozen(C86,'consumer.py','7aebc86c096103cb3aaa4facf85daa190664562b194bdee5dacf1e00cc0f9e0d','_b123_C86')

def calendar_rows(raw):
    with gzip.open(io.BytesIO(raw),'rt',encoding='utf-8') as f:
        return list(csv.DictReader(f))

def schedule(rows,observations):
    source=load_frozen(D65,'node_plan.py','846c5c8a9a5a92081f8668dfa7b19d8c624c1b0eab7cd67cab53af2226f5043b','_b123_D65_calendar')
    days=list(observations)
    need(days and days==sorted(set(days)),'DISTINCT_ORDERED_OBSERVATION_SESSIONS')
    sessions=source.Sessions(rows)
    plan=source.NodePlan(sessions,{})
    for day in days:
        need(day in sessions.index,'OBSERVATION_MUST_BE_AN_XNAS_SESSION')
        decision,close=sessions.at(sessions.index[day]+1)
        key=plan.dated(decision)
        yield dict(observation_session=day,decision_session=decision,quote_ready_at=close.isoformat(),
                   qualification_asof_at=close.isoformat(),score_at=(close+timedelta(seconds=1)).isoformat(),
                   qualification_node=plan.nodes[key],actual_published_at=None,actual_available_at=None,
                   conditional_date_state_reconstruction=True,strict_known_at_proven=False)

FLAG_COLUMNS=('venue_has_paired_history_events','venue_has_valid_paired_history_events',
              'known_unpaired_venue_event_history','paired_subset_eligible')
VENUE_BASIS=('PAIRED_EXCHANGE_EVENTS_PLUS_LIFE','LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION')

def render_day(q,appointment):
    """One D66-compatible date plus explicit v2.1 venue-assumption sidecar."""
    import numpy as np
    node=appointment['qualification_node']
    day=appointment['decision_session']
    need(q.next_day[appointment['observation_session']]==day
         and node['date_key']==day and node['key']=='DAY:'+day
         and appointment['qualification_asof_at']==node['asof_at']==appointment['quote_ready_at']
         and appointment['actual_published_at'] is appointment['actual_available_at'] is None
         and appointment['strict_known_at_proven'] is False,
         'EXACT_DAILY_CONSUMPTION_CLOCK')
    from datetime import datetime
    expected=datetime.fromisoformat(node['asof_at'])+timedelta(seconds=1)
    need(expected==datetime.fromisoformat(appointment['score_at']),'EXACT_SCORE_ONE_SECOND_LATER')
    frame=q.query_state(day)
    out=q.for_node(node,consumer_asof=appointment['score_at'],frame=frame)
    need(out['roster_consumable'],'MODEL_CLOCK_NOT_CONSUMABLE')
    cells=out['candidates']
    axis=np.asarray(q.native_axis,dtype=np.int64)
    codes={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
    reasons=sorted({x['reason'] for x in cells})
    need(len(reasons)<=256,'D66_UINT8_REASON_CARRIER')
    reason={v:k for k,v in enumerate(reasons)}
    need(tuple(int(x['native_security_id']) for x in cells)==q.native_axis,'CANONICAL_COMPLETE_NATIVE_AXIS')
    def array(seq,dtype):
        return np.fromiter(seq,dtype=dtype,count=len(axis)).reshape(1,-1)
    axes=dict(native=axis,date=np.asarray([day],dtype='U10'),master_line=np.asarray(q.master_lines,dtype=np.int32),
        state=array((codes[x['state']] for x in cells),np.uint8),
        reason=array((reason[x['reason']] for x in cells),np.uint8))
    for k in ('life_line','exchange_line','sic_line'):
        axes[k]=array((x['locators'].get(k,0) for x in cells),np.int32)
    axes['transition_packbits']=np.packbits(array((x['transition_adjacent'] for x in cells),bool),axis=1,bitorder='little')
    venue=np.zeros(len(axis),dtype=np.uint8)
    for i,name in enumerate(FLAG_COLUMNS):
        s=frame[name]
        need(str(s.dtype) in ('bool','boolean') and not s.isna().any(),'VALID_V21_HISTORICAL_EVIDENCE_FLAGS')
        venue|=np.asarray(s,dtype=np.uint8)<<i
    b=frame['venue_evidence_basis'].tolist()
    need(set(b)<=set(VENUE_BASIS),'UNCHANGED_V21_VENUE_ASSUMPTIONS')
    axes['venue_flags']=venue.reshape(1,-1)
    axes['venue_basis']=array((VENUE_BASIS.index(x) for x in b),np.uint8)
    counts=dict(Counter(x['state'] for x in cells))
    idx=dict(origin=q.origin+'_NATIVE_PREPARED_QUALIFICATION_ONLY',
      dates=[dict(date=day,counts=counts,nodes=[dict(key=node['key'],policy=node['policy'],known_at=node['known_at_model'])])],
      state_codes=codes,reason_codes=reason,source_locator_pins=q.source_pins,exact_native_axis_count=len(axis),
      actual_published_at=None,actual_available_at=None,selected_targets_are_separate=True,
      venue_flags=list(FLAG_COLUMNS),venue_basis=list(VENUE_BASIS),strict_known_at_proven=False)
    return axes,idx

def qualification_batches(q,appointments):
    """Stream one day at a time. Caller owns activation, input manifest and output commits."""
    for row in appointments:
        yield row,render_day(q,row)

def price_bucket_states(provider,appointment,buckets):
    """C86 is the roster authority. Modulo 64 limits outputs after tri-state reconstruction."""
    node=appointment['qualification_node']
    roster=provider.for_node(node,consumer_asof=appointment['score_at'])
    buckets=set(buckets)
    need(buckets and all(type(b) is int and 0<=b<64 for b in buckets),'EXACT_NATIVE_BUCKETS')
    return {b:{k:tuple(sorted(n for n in getattr(roster,k) if n%64==b))
                  for k in ('eligible','excluded','unknown')} for b in sorted(buckets)}
