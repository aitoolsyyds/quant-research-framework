"""Independent C124 readback over only the newly written qualification artifacts."""
from collections import Counter
from datetime import datetime,timedelta
from pathlib import Path
import hashlib
import io
import json
import os
import sys

import numpy as np

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
ENTRY=NUM/'C_技术265八日资格实际入口准备_v123'
OUT=ENTRY/'real_eight_daily_qualification_v1'
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
RELEASE=CTL/'C123八日完整股票资格实际执行放行_v1.json'


def body(p, expected=None):
    buf=p.read_bytes()
    pin=dict(path=str(p),bytes=len(buf),sha256=hashlib.sha256(buf).hexdigest())
    assert expected in (None,pin,pin['sha256'])
    return buf,pin


def write(name,obj):
    with (HERE/name).open('x',encoding='utf-8') as f:
        json.dump(obj,f,ensure_ascii=False,sort_keys=True,indent=2)
        f.write('\n')


def ids_digest(ids):
    return hashlib.sha256(json.dumps(ids,separators=(',',':')).encode()).hexdigest()


def main():
    raw, auth_pin=body(RELEASE,'6aa13af63c8060a882d76a48f11be32fc45b965d2bad599ae20dda78ef7e6ad2')
    auth=json.loads(raw)
    rdesc=auth['readset']
    raw,_=body(Path(rdesc['path']),rdesc)
    readset=json.loads(raw)
    raw,ready_pin=body(OUT/'READY.json')
    ready=json.loads(raw)
    assert (ready['status'],ready['pid'],ready['dates'],ready['candidate_positions'],ready['origin'])==(
        'C123_QUALIFICATION_ONLY_READY',78330,8,168416,'REAL')
    assert ready['effects'] is False and ready['formula_calls']==0 and ready['caps']==auth['caps']
    assert ready['price_days_for_separate_release']==readset['price_dates_for_separate_release']
    source_reads=ready['body_reads']
    allowed={p['path']:p for p in readset['files_once'].values()}
    assert len(source_reads)==6 and set(allowed)=={x['path'] for x in source_reads}
    assert all(x['exact_match'] and allowed[x['path']]['bytes']==x['bytes'] for x in source_reads)
    assert sum(x['bytes'] for x in source_reads if x['category']=='prepared')==1657022
    source_roles={x['path']:role for role,x in readset['files_once'].items()}
    assert {source_roles[x['path']] for x in source_reads if x['category']=='prepared'}=={
        'independent_monthly_anchor_bits','compressed_prepared_intervals'}
    anchor_days={'2010-01-28':('201001','month_end'),'2010-01-29':('201001','next_session'),
                 '2020-12-30':('202012','month_end'),'2020-12-31':('202012','next_session')}
    entries={}; state_counts=Counter(); actual_axis=None
    summary=[]; own_pins=[ready_pin]
    for commit_ref, slot in zip(ready['commits'],readset['appointment_clocks'],strict=True):
        obs=slot['observation_session']
        assert obs not in entries and Path(commit_ref['path'])==OUT/f'{obs}.commit.json'
        raw,p=body(Path(commit_ref['path']),commit_ref); own_pins.append(p)
        c=json.loads(raw)
        assert c['observation_session']==obs and c['decision_session']==slot['decision_session']
        assert all(c[key]==slot[key] for key in ('qualification_asof_at','score_at'))
        assert datetime.fromisoformat(c['score_at'])-datetime.fromisoformat(c['qualification_asof_at'])==timedelta(seconds=1)
        assert c['actual_published_at'] is c['actual_available_at'] is None
        assert c['candidate_positions']==21052
        array=c['files']['array']; index=c['files']['index']
        assert Path(array['path'])==OUT/f'{obs}.npz' and Path(index['path'])==OUT/f'{obs}.json'
        raw,p=body(Path(index['path']),index); own_pins.append(p)
        j=json.loads(raw)
        node=slot['qualification_node']
        assert j['dates']==[dict(date=c['decision_session'],counts=c['counts'],
            nodes=[dict(key=node['key'],known_at=node['known_at_model'],policy=node['policy'])])]
        assert j['origin']=='REAL_NATIVE_PREPARED_QUALIFICATION_ONLY' and j['exact_native_axis_count']==21052
        assert j['actual_available_at'] is j['actual_published_at'] is None and j['strict_known_at_proven'] is False
        assert j['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
        assert j['source_locator_pins']=={Path(v['path']).name:v for v in readset['no_open_source_reference']}
        raw,p=body(Path(array['path']),array); own_pins.append(p)
        with np.load(io.BytesIO(raw),allow_pickle=False) as arr:
            assert arr['native'].shape==(21052,) and len(set(map(int,arr['native'])))==21052
            assert arr['date'].tolist()==[c['decision_session']]
            native=list(map(int,arr['native']))
            if actual_axis is None: actual_axis=native
            assert native==actual_axis
            for key in ('state','reason','venue_flags','venue_basis','life_line','exchange_line','sic_line'):
                assert arr[key].shape==(1,21052) and arr[key].dtype.kind in 'iu'
            assert arr['master_line'].shape==(21052,) and arr['transition_packbits'].shape==(1,(21052+7)//8)
            assert set(map(int,arr['reason'][0]))<=set(j['reason_codes'].values())
            s=list(map(int,arr['state'][0]))
            assert set(s)<=set(j['state_codes'].values())
            by_state={k:sum(x==v for x in s) for k,v in j['state_codes'].items()}
            assert {k:v for k,v in by_state.items() if v}==c['counts']
            state_counts.update(by_state)
            for bucket in (35,44):
                report=c['buckets'][str(bucket)]
                for state,code in j['state_codes'].items():
                    expect=sorted(n for n,v in zip(native,s,strict=True) if n%64==bucket and v==code)
                    val=report[state.lower()]
                    assert val==dict(ids=expect,count=len(expect),ids_sha256=ids_digest(expect))
                assert report['price_component_slots_if_separately_released']==316*report['eligible']['count']
        anchor=c['anchors']
        if obs in anchor_days:
            assert (anchor['period'],anchor['role'],anchor['compared_native_count'])==(*anchor_days[obs],21052)
        else:
            assert anchor is None
        entries[obs]=dict(commit=commit_ref,counts=c['counts'],buckets=c['buckets'],
                          anchor=anchor,decision_session=c['decision_session'])
        if anchor: summary.append(anchor)
    assert list(entries)==auth['observations'] and ready['anchors']==summary and len(summary)==4
    assert (entries['2020-12-31']['buckets']['35']['eligible']['count'],
            entries['2020-12-31']['buckets']['44']['eligible']['count'])==(51,34)
    assert sum(state_counts.values())==168416 and sum(x['bytes'] for x in own_pins)<auth['caps']['output_bytes']
    assert ready['peak_rss_bytes']<=auth['caps']['rss_bytes'] and ready['control_bytes']<=auth['caps']['control_bytes']
    assert (HERE/'native.exit').read_text().strip()=='0'
    result=dict(status='C124_REAL_QUALIFICATION_READBACK_PASS',states=dict(state_counts),dates=entries,
                release=auth_pin,ready=ready_pin,linked_output_pins=own_pins,producer_pid=ready['pid'],
                verifier_pid=os.getpid(),input_ledger=source_reads,output_verified_bytes=sum(x['bytes'] for x in own_pins),
                control_bytes=ready['control_bytes'],peak_rss_bytes=ready['peak_rss_bytes'],
                anchor_comparisons_reported_by_producer=summary,
                original_qualification_sources_opened=0,real_price_opens=0,verifier_prepared_input_opens=0,effects=False)
    write('qualification_readback.json',result)
    print(f'C124_READBACK_DONE pid={os.getpid()} states={dict(state_counts)}',flush=True)


if __name__=='__main__':
    main()
