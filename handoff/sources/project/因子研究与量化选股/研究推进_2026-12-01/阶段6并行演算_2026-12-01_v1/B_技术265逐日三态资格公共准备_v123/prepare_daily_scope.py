"""Freeze all 4,024 observation clocks and a five-session qualification-only pilot."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys

from daily_qualification import HERE,NUM,calendar_rows,need,schedule

CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
D63=NUM/'D_四锚点参考节点与资格供给_v63'
D65=NUM/'D_资格节点边界与压缩预算修复_v65'
D66=NUM/'D_四锚点109日资格名册恢复_v66'
C92=NUM/'C_PRICE188正式首批准备_v92'
MIB=2**20

def read(p,expected):
    data=p.read_bytes()
    ref=dict(path=str(p),bytes=len(data),sha256=sha256(data).hexdigest())
    need(ref['sha256']==expected if type(expected) is str else
         all(ref[k]==expected[k] for k in ref),'EXACT_PUBLIC_PIN')
    return data,ref

def doc(p,expected):
    data,ref=read(p,expected)
    return json.loads(data),ref

def save(name,obj):
    p=HERE/name
    data=(json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(',',':'))+'\n').encode()
    with p.open('xb') as f:
        f.write(data)
    return dict(path=str(p),bytes=len(data),sha256=sha256(data).hexdigest())

def main():
    readset,readset_ref=doc(D63/'scope/prepared_readset.json',
         'ccd3ac08b006dd5e2b20e663eb2fd0239a1772212971213f0e851754025873dc')
    inflate,inflation=doc(D65/'inflate_receipt.json',
         '9cc101504a7621dd4d62a7b77b81562b758fa3744694e020f00f40095914bb52')
    d66,dr=doc(D66/'delivery_manifest.json','6935a668b88c90ce0305384f4613582ead886bc33e3547ad3e9477895c31b489')
    _,accepted_d66=doc(CTL/'D66完整资格名单中控独立限定验收_v1.json',
        '24f4ff1737c7bc07004bbecc2ece49f11e55796b74ea608eea05f98512c3fab8')
    _,accepted_c86=doc(CTL/'C86资格三态与月量模型时钟中控独立验收_v1.json',
        '9dd75389a3e5ddd69890288cd66b2f97965d1a42869f7190f24a8345fdb89687')
    small=d66['linked_producer_outputs']['index.json']
    historical,_=doc(Path(small['path']),small)
    c,cr=doc(C92/'scope_and_readplan.json','b9b9d762993c655814f118663c7485a8cded2e07d0fce01d90942ebf756037ae')
    input_files=readset['files_once']
    cal=input_files['calendar']
    deny={p['path'] for p in (input_files['compressed_prepared_intervals'],input_files['independent_monthly_anchor_bits'],
                              d66['linked_producer_outputs']['rosters.npz'],*readset['engine_source_reference_only'])}
    forbidden=[]
    def guard(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if str(p) in deny or p.suffix in {'.parquet','.npz','.arrow','.zip'} or (p.suffix=='.gz' and str(p)!=cal['path']):
                forbidden.append(str(p));raise ValueError('ONLY_PUBLIC_CALENDAR_AND_CONTROLS')
    sys.addaudithook(guard)
    raw,_=read(Path(cal['path']),cal)
    rows=calendar_rows(raw)
    days=[r['session_date'] for r in rows if '2010-01-01'<=r['session_date']<='2025-12-31']
    axis=list(schedule(rows,days))
    by_year=Counter(x['observation_session'][:4] for x in axis)
    need(len(days)==len(axis)==4024 and axis[0]['observation_session']=='2010-01-04'
         and axis[-1]['observation_session']=='2025-12-31' and axis[-1]['decision_session']=='2026-01-02'
         and by_year==dict(zip(map(str,range(2010,2026)),[252,252,250,252,252,252,252,251,251,252,253,252,251,250,252,250]))
         and c['date_axis']['calendar_pin']['sha256']==cal['sha256'],'EXACT_4024_XNAS_SESSION_DOMAIN')
    dates={'2020-12-29','2020-12-30','2020-12-31','2021-01-04','2021-01-05'}
    selected=[x for x in axis if x['observation_session'] in dates]
    overlap=next(x for x in selected if x['observation_session']=='2020-12-31')
    historic=next(x for x in historical['dates'] if x['date']==overlap['decision_session'])
    delayed=next(x for x in historic['nodes'] if x['key']=='DELAYED:202012')
    need(len(selected)==5 and overlap['quote_ready_at']==c['date_axis']['quote_ready']
         and overlap['decision_session']==c['date_axis']['qualification_day']
         and overlap['score_at']==c['date_axis']['signal_at']==delayed['known_at']
         and historic['counts']==c['pool']['counts']=={'EXCLUDED':18056,'ELIGIBLE':2590,'UNKNOWN':406},
         'ALREADY_ACCEPTED_OVERLAP_CLOCK_AND_COUNTS')
    roster_targets=[]
    for row in c['cache_buckets']:
        if row['bucket'] in (35,44):
            b=row['bucket']
            ids=[x['native'] for x in row['targets']]
            need(len(ids)==len(set(ids)) and set(ids)=={x for x in c['pool']['native_ids'] if x%64==b},'EXACT_ALREADY_ACCEPTED_OVERLAP_TARGETS')
            roster_targets.append(dict(bucket=b,accepted_20201231_eligible_ids=ids,
                 accepted_cache_input_manifest=row['input_manifest'],cache_parts_metadata_only=row['parts']))
    need(len(roster_targets)==2 and not forbidden,'PILOT_NO_QUOTE_INPUT')
    ax=save('observation_axis_4024.json',dict(profile='C92_OBSERVATION_NEXT_XNAS_CLOSE_PLUS_ONE_SECOND',
        public_calendar=cal,epochs=axis,year_counts=by_year,strict_PIT_claim=False,actual_qualification_materialized=False))
    expected=inflate['inflated_exact_bytes']
    need(inflate['source_pin']==input_files['compressed_prepared_intervals'] and expected==37947763
         and sum(input_files[k]['bytes'] for k in ('compressed_prepared_intervals','independent_monthly_anchor_bits'))==1657022,
         'D66_EXISTING_PREPARED_INPUT_EXACT_CAP')
    out=save('pilot_35_44_readset_template.json',dict(status='PUBLIC_PLAN_NOT_REAL_READ_RELEASE',axis=ax,
        pilot_observations=selected,scope='full native classification for five decision dates; output use restricted to 35/44',
        universe_native_classes=21052,pilot_candidate_positions=5*21052,all_session_candidate_positions=4024*21052,
        existing_prepared_files_once=input_files,d63_readset_origin=readset_ref,d65_inflate_control=inflation,
        d66_manifest=dr,d66_known_anchor_index=small,d66_controller_acceptance=accepted_d66,
        c86_controller_acceptance=accepted_c86,c92_accepted_anchor_scope=cr,
        crosscheck_20201231=dict(decision=overlap['decision_session'],score=overlap['score_at'],
            d66_delayed_node=delayed,existing_full_count=historic['counts'],targets=roster_targets,
            method='new validated v2.1 DAY state compared with the already accepted A66 next_session eligible and unknown bits; C92 exact two bucket eligible IDs compared separately'),
        reference_sources_trace_only_never_open=readset['engine_source_reference_only'],
        proposed_resource_cap=dict(raw_qualification_opens=0,prepared_encoded=1657022,inflate_exact=expected,
             inflate_cap=64*MIB,control=32*MIB,rss=1024*MIB,output=16*MIB,queries=5,
             disk_reserve=8*1024*MIB,threads=2,quote_price_measured_opens=0),
        staged_full_run=dict(state='NOT_RELEASED_UNMEASURED',batch='one observation date per query and complete monthly/yearly output chunks',
           output_planning='stream C86-compatible state arrays and paired/unpaired evidence; retain per-chunk locator/index and full census tally',
           estimate='84,713,248 census positions. Exact full output, runtime and resource allocation depend on pilot measurements.'),
        public_calendar_requested_once_bytes=len(raw),actual_prepared_reads=0,actual_roster_queries=0,effects=False,
        native_pid=os.getpid(),peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
    print(json.dumps(dict(pid=os.getpid(),axis=ax,pilot=out,observations=len(days),prepared_payload_reads=0),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
