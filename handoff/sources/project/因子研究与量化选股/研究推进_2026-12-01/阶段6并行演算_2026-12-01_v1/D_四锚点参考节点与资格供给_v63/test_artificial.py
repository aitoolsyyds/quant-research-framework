"""Artificial membership and input-only materializer regression. No factor calls."""
from copy import deepcopy
from datetime import datetime
import gzip
import io
import json
import os
from pathlib import Path
import resource
import sys

HERE=Path(__file__).resolve().parent
for name in ('OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS'):
    os.environ[name]='2'

import numpy as np
import pyarrow as pa

from materialize import materialize, saved_json
from node_plan import ENGINE, NodePlan, Sessions, clock
from qualification import Qualification, bind_engine, checked_history_edge

pa.set_cpu_count(2)
pa.set_io_thread_count(2)

BASE='/D63-ARTIFICIAL-NEVER-OPEN'
CANON=BASE+'/project/qualdata/derived_dataset/review_batch_v2_1/batch_interface_v2_1.json'
ROOT=str(Path(CANON).parent.parent / 'derived')
CAL=BASE+'/xnas.csv.gz'
NAMES={'security_master_native.csv': ('permaticker','ticker','category','isdelisted','lastpricedate'),
       'exchange_intervals_vendor_reconstruction.csv':('ticker','start_date','end_date_inclusive','exchange'),
       'sic_intervals_vendor_reconstruction.csv':('ticker','start_date','end_date_exclusive','sic_code'),
       'listing_life_boundaries.csv':('ticker','prior_unit_tickers','listed_dates','initiated_dates','last_trade_exit_dates','common_unit_separation_dates','start_evidence'),
       'paired_historical_events.csv':('ticker','event_family','pair_valid','date','from_value','to_value')}
MASTER,EXCHANGE,SIC,LIFE,EVENTS=NAMES


def fixture():
    raw={name:dict(path=f'{ROOT}/{name}',fields=list(cols)) for name,cols in NAMES.items()}
    tables={key:[] for key in NAMES}
    def insert(name,*values):
        row=dict(zip(NAMES[name],values,strict=True))
        table=tables[name]
        row.update(_source_line=len(table)+2,_source_path=raw[name]['path'])
        table.append(row)

    for i in range(1,21053):
        t=f'T{i}'
        start='2010-01-01' if i<=5 else '2025-01-01'
        exit_day='2020-01-02' if i==2 else ''
        insert(MASTER,str(i),t,'Domestic Common Stock','Y' if exit_day else 'N',exit_day)
        insert(LIFE,t,'',start,'',exit_day,'','ARTIFICIAL_LISTING')
        insert(SIC,t,'2010-01-01','','1010')
        if i==1:
            insert(EXCHANGE,t,'2010-01-01','2020-01-02','NYSE')
            insert(EXCHANGE,t,'2020-01-03','','NASDAQ')
        elif i!=3:
            insert(EXCHANGE,t,'2010-01-01','','NASDAQ')
    insert(EVENTS,'T1','exchange','True','2020-01-03','NYSE','NASDAQ')
    small={'exchange_chain_issues.json':[],'sic_chain_issues.json':[{'ticker':'T5'}]}
    raw.update({key:dict(path=f'{ROOT}/{key}',fields=['ticker']) for key in small})
    dates=['2019-12-30','2019-12-31','2020-01-02','2020-01-03','2020-01-06','2020-01-07']
    rows=[dict(session_date=d,open=d+'T14:30:00+00:00',close=d+'T21:00:00+00:00') for d in dates]
    csv_string='session_date,open,close\n'+'\n'.join(','.join(r[k] for k in ['session_date','open','close']) for r in rows)+'\n'
    calendar=gzip.compress(csv_string.encode(),mtime=0)
    return (dict(datasets={'security_master':raw[MASTER]['path']},calendar={'path':CAL}),
            dict(tables=tables,small_json=small),calendar,raw,rows)


def check_artificial():
    data,prepared,cal,raw,rows=fixture()
    seen=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],str) and args[0].startswith(BASE):
            seen.append(args[0])
            raise AssertionError('attempted implicit input read')
    sys.addaudithook(audit)
    engine=(ENGINE/'universe.py').read_bytes()
    predicate=(ENGINE/'legacy_v2_rule.py').read_bytes()
    bound=bind_engine(engine,predicate,CANON,data,prepared,cal,raw)
    q=Qualification(bound,origin='ARTIFICIAL',source_pins=raw)
    U='2020-01-02T21:00:00+00:00'
    V='2020-01-03T21:00:01+00:00'
    a={'201912':dict(endpoint='2019-12-31',endpoint_close='2019-12-31T21:00:00+00:00',
                     delayed_date='2020-01-02',score_at='2020-01-02T21:00:01+00:00',
                     selected_native_ids=[4],delayed_eligible_count=2)}
    builder=NodePlan(Sessions(rows),a)
    reference=builder.dated('2020-01-02')
    target=builder.define('DELAYED:FIXTURE','XNAS_COMMON_NATIVE_V2_1','2020-01-03','2020-01-02',
                          clock(V),clock(V),'ARTIFICIAL_NEXT_CLOSE_PLUS_ONE',enumerated=True)
    p=q.for_node(builder.nodes[reference])
    o=q.for_node(builder.nodes[target])
    checks=[]
    def check(name,yes):
        if not yes:
            raise AssertionError(name)
        checks.append(name)
    check('candidate_namespace_complete',len(p['candidates'])==21052 and p['complete_candidate_census'])
    check('last_trade_session_inclusive_and_other_exchange_excluded',p['eligible']==[2,4] and 1 in p['excluded'])
    check('next_session_add_and_remove',o['eligible']==[1,4] and 2 in o['excluded'])
    check('unknown_not_remapped_to_excluded',p['unknown']==o['unknown']==[3,5])
    check('target_subset_separate_from_reference',set([4])<set(p['eligible']) and p['eligible']!=o['eligible'])
    check('partition_all_candidates',len(p['unknown'])+len(p['excluded'])+len(p['eligible'])==21052)
    check('original_csv_locators',p['candidates'][0]['locators']=={'master_line':2,'life_line':2,'exchange_line':2,'sic_line':2}
          and o['candidates'][0]['locators']['exchange_line']==3)
    check('unknown_interval_no_invented_location','exchange_line' not in p['candidates'][2]['locators'])
    check('qualification_assumed_and_actual_null',o['modeled_known_at']==V and o['actual_published_at'] is None and o['actual_available_at'] is None)
    before=q.for_node(builder.nodes[target],consumer_asof='2020-01-03T21:00:00+00:00')
    check('one_second_future_not_consumable',not before['roster_consumable'] and before['reason']=='HELD_FUTURE_QUALIFICATION_CLOCK')
    unknown=q.for_node(dict(builder.nodes[target],known_at_model=None))
    check('unknown_clock_still_complete_diagnostic_census',not unknown['roster_consumable'] and unknown['reason']=='HELD_UNKNOWN_QUALIFICATION_CLOCK' and unknown['eligible']==o['eligible'])
    timestamped_too_early=q.for_node(dict(builder.nodes[target],
        known_at_model='2020-01-03T21:00:00+00:00',
        policy='A66_A67_FIRST_NEXT_XNAS_SESSION_CLOSE_PLUS_ONE_CONDITIONAL'))
    check('caller_cannot_backdate_next_session_clock',
          timestamped_too_early['reason']=='HELD_QUALIFICATION_CLOCK_BEFORE_POLICY')
    common=dict(domain='XNAS_COMMON_NATIVE_V2_1',asof_at=U)
    check('C68_hold_future_lag',checked_history_edge(common,dict(common,asof_at=V))=='HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF')
    check('C68_same_instant_offset_is_valid',checked_history_edge(common,dict(common,asof_at='2020-01-03T02:30:00+05:30')) is None)
    check('C68_historical_lag_not_target_asof',checked_history_edge(dict(common,asof_at=V),common) is None)
    try:
        q.for_node(dict(builder.nodes[target],domain='NATIVE_FULL_MARKET_REFERENCE_NOT_XNAS_FILTER'))
    except ValueError:
        checks.append('Beta_market_node_cannot_receive_XNAS_roster')
    else:
        raise AssertionError('Beta substitution')
    try:
        q.for_node(builder.nodes[target],frame=q.query_state('2020-01-02'))
    except ValueError:
        checks.append('cross_date_frame_rejected')
    else:
        raise AssertionError('cross-date frame binding')
    try:
        bad=deepcopy(prepared)
        bad['tables'][MASTER][0]['_source_line']=4
        bind_engine(engine,predicate,CANON,data,bad,cal,raw)
    except ValueError:
        checks.append('malformed_source_line_rejected')
    else:
        raise AssertionError('malformed line admitted')
    end=builder.dated('2019-12-31')
    delayed=builder.delayed('201912')
    subset={key:builder.nodes[key] for key in (end,delayed)}
    artificial_plan=dict(anchors=a,nodes=list(subset.values()),edges=[],unique_XNAS_state_dates=2)
    # Independent literal state masks feed the A66 equality checkpoints. Similar inputs
    # for both dates by design; the following-date change was checked separately above.
    ns=np.arange(1,21053,dtype=np.int64)
    er=np.packbits(np.isin(ns,[2,4])[None,:],axis=1,bitorder='little')
    ur=np.packbits(np.isin(ns,[3,5])[None,:],axis=1,bitorder='little')
    independent=io.BytesIO()
    np.savez_compressed(independent,ids=ns,periods=np.array(['201912']),
                        month_end_eligible=er,month_end_unknown=ur,next_session_eligible=er,next_session_unknown=ur)
    destination=HERE/'artificial_run'
    destination.mkdir()
    run=materialize(q,artificial_plan,independent.getvalue(),destination)
    check('artificial_materialized_with_one_namespace_per_date',run['candidate_rows']==2*21052 and run['anchor_A66_matches']==2)
    check('fixture_output_preserves_ARTIFICIAL_origin',json.loads((destination/'index.json').read_bytes())['origin'].startswith('ARTIFICIAL'))
    check('no_implicit_source_open',not seen)
    saved_json(destination/'test_result.json',dict(status='PASS_ARTIFICIAL_INPUT_ONLY',PID=os.getpid(),
        finished=datetime.now().astimezone().isoformat(),checks=checks,materialization=run,
        qualification_payload_reads=0,formula_calls=0,labels=0,pyarrow_cpu_threads=pa.cpu_count(),
        pyarrow_io_threads=pa.io_thread_count(),rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
    print(f'ARTIFICIAL PID {os.getpid()} {len(checks)} checks; materialized fixture candidate slots {run["candidate_rows"]}',flush=True)


if __name__=='__main__':
    check_artificial()
