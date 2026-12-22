"""Pack the original daily qualification arrays in atomic per-year receipts."""
from collections import Counter
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import shutil

import numpy as np

STATIC = ('native', 'master_line')
DAILY = ('state','reason','life_line','exchange_line','sic_line','transition_packbits','venue_flags','venue_basis')
CODES = {'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def raw_json(x):
    return (json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()


def pin(p):
    with p.open('rb') as f:
        return dict(path=str(p),bytes=p.stat().st_size,sha256=file_digest(f,'sha256').hexdigest())


def put(path, data):
    temp=path.with_name(path.name+'.pending')
    with temp.open('xb') as f:
        f.write(raw_json(data))
        f.flush()
        os.fsync(f.fileno())
    os.link(temp,path)
    temp.unlink()
    return pin(path)


def write_year(out, appointments, batches, consumer, sessions, *, origin, expected_axis,
               approval, caps, rss, prior_output, on_date=lambda task, arrays:None):
    days=[r['observation_session'] for r in appointments]
    need(days and days==sorted(set(days)) and len({d[:4] for d in days})==1,'ONE_ORDERED_OBSERVATION_YEAR')
    year=days[0][:4]
    dest=out/year
    dest.mkdir()
    static=None
    matrix={}
    entries=[]
    reasons={}
    checks=[]
    established=None
    axis_hashes={}
    for i,(want,(got,(axis,idx))) in enumerate(zip(appointments,batches,strict=True)):
        need(got==want and set(axis)==set(STATIC+DAILY+('date',)),'EXACT_RENDERED_APPOINTMENT_AND_COLUMNS')
        day=want['decision_session']
        event=idx['dates']
        need(len(event)==1 and axis['date'].tolist()==[day] and event[0]['date']==day
             and idx['state_codes']==CODES and idx['exact_native_axis_count']==expected_axis,
             'EXACT_RENDERED_DECISION_DAY')
        if static is None:
            static={k:axis[k].copy() for k in STATIC}
            need(static['native'].shape==(expected_axis,) and np.unique(static['native']).size==expected_axis
                 and static['master_line'].shape==static['native'].shape,'COMPLETE_CANDIDATE_AXIS')
            matrix={k:np.empty((len(days),axis[k].shape[1]),dtype=axis[k].dtype) for k in DAILY}
            total_bytes=sum(x.nbytes for x in (*matrix.values(),*static.values()))
            need(total_bytes<=caps['year_arrays_bytes'],'YEAR_UNCOMPRESSED_ARRAY_CAP')
            established={k:v for k,v in idx.items() if k not in ('dates','reason_codes')}
            axis_hashes={k:sha256(v.tobytes()).hexdigest() for k,v in static.items()}
        need(all(np.array_equal(static[k],axis[k]) for k in STATIC)
             and established=={k:v for k,v in idx.items() if k not in ('dates','reason_codes')},
             'STATIC_EVIDENCE_OR_SCHEMA_DRIFT')
        r=idx['reason_codes']
        need(sorted(r.values())==list(range(len(r))) and np.isin(axis['reason'],list(r.values())).all(),
             'DAY_REASON_CODEBOOK')
        reasons[day]=r
        for k in DAILY:
            need(axis[k].shape==(1,matrix[k].shape[1]) and axis[k].dtype==matrix[k].dtype,'COLUMN_SHAPE_OR_DTYPE_DRIFT')
            matrix[k][i]=axis[k][0]
        counts=event[0]['counts']
        need(all(counts.get(k,0)==int((axis['state'][0]==v).sum()) for k,v in CODES.items()) and
             sum(counts.values())==expected_axis,'EXACT_THREE_STATE_COUNTS')
        entries.append(event[0])
        check=on_date(want,axis)
        if check is not None:
            checks.append(check)
        need(rss()<=caps['rss_bytes'],'YEAR_RENDER_RSS')
    need(len(entries)==len(days),'COMPLETE_YEAR_CENSUS')
    decision_days=[d['date'] for d in entries]
    need(decision_days==sorted(set(decision_days)),'ONE_SLOT_PER_DECISION_DAY')
    arrays=static|matrix|{'date':np.asarray(decision_days,dtype='U10')}
    draft=dest/'roster.npz.pending'
    output=dest/'roster.npz'
    need(shutil.disk_usage(out).free >= caps['reserve_bytes']+caps['year_output_bytes'],
         'RESERVE_BEFORE_YEAR_WRITE')
    with draft.open('xb') as f:
        np.savez_compressed(f,**arrays)
        f.flush()
        os.fsync(f.fileno())
    index=established|dict(dates=entries,reason_encoding='DAY_LOCAL_UINT8',
        reason_codes_by_decision_date=reasons,appointments=appointments,static_axis_hashes=axis_hashes,
        observation_year=year,policy='C136_YEARLY_D66_COMPATIBLE_V1',approval=approval)
    budget=caps['year_output_bytes']
    need(draft.stat().st_size+len(raw_json(index))+(256<<10)<=budget and
         prior_output+draft.stat().st_size+len(raw_json(index))+(256<<10)<=caps['total_output_bytes'] and
         shutil.disk_usage(out).free>=caps['reserve_bytes'],'YEAR_ENCODED_AND_CUMULATIVE_CAP')
    with np.load(draft,allow_pickle=False) as z:
        need(set(z.files)==set(arrays),'EXACT_PACK_COLUMNS')
        for k,x in arrays.items():
            value=z[k]
            need(value.dtype==x.dtype and np.array_equal(value,x),'EXACT_CANDIDATE_BYTES: '+k)
            need(rss()<=caps['rss_bytes'],'YEAR_READBACK_RSS')
    # The C86 constructor checks counts, node identity, model clock, and candidate locators.
    roster=consumer.PreparedRosterProvider(arrays,index,[x['qualification_node'] for x in appointments],sessions,
                      origin=origin,roster_locator=str(output),index_locator=str(dest/'index.json'))
    for i in {0,len(appointments)-1}:
        task=appointments[i]
        actual=roster.for_node(task['qualification_node'],consumer_asof=task['score_at'])
        need(len(actual.eligible|actual.excluded|actual.unknown)==expected_axis,'C86_CONSUMER_FULL_AXIS')
    del roster
    need(rss()<=caps['rss_bytes'],'C86_PROVIDER_RSS')
    os.link(draft,output)
    draft.unlink()
    index_ref=put(dest/'index.json',index)
    tallies=Counter()
    for ev in entries:
        tallies.update(ev['counts'])
    result=dict(year=year,observations=len(days),candidate_positions=expected_axis*len(days),counts=tallies,
                first_observation=days[0],last_observation=days[-1],last_decision=decision_days[-1],
                price_component_slots=316*tallies['ELIGIBLE'],anchors=checks,approval=approval,
                array=pin(output),index=index_ref,actual_available_at=None,actual_published_at=None,price_calls=0,effects=False)
    return put(dest/'COMMIT.json',result),tallies
