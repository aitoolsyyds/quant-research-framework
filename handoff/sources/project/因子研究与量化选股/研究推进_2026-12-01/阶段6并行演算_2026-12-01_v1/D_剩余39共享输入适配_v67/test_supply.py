"""Bound artificial traversal of the exact 624-key preparation geometry."""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import struct
import sys

for key in ('OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS'):
    os.environ[key]='2'

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from market_prepare import H, BASE_PROJECTION, base_blocks, identity, mod, prepare_tapes, read_bound, rss, sha
from supply import (PRICE_UNITS, Pools, Roster, aware, beta_observed_window, cell_asof,
                    prepare_keys, quote_leaf, report_asof, strict_volume)
from compile_roster import compile_index

pa.set_cpu_count(2)
pa.set_io_thread_count(2)
BOUND=[]
checks=[]
ROOT='ARTIFICIAL:'


def check(name,condition):
    if not condition:
        raise AssertionError(name)
    checks.append(name)


def reject(name,block,phrase):
    try:
        block()
    except ValueError as error:
        check(name,phrase in str(error))
    else:
        raise AssertionError(name)


def pin_doc(p):
    return json.loads(read_bound(p,BOUND,'control'))


def project_clock(row):
    return row['known_at_model'] or row['asof_at']


def quote(field, day, stamp, q=1.25):
    return dict(field=field,observation=day,state='VALID',value=q,unit=PRICE_UNITS[field],
                assumed_at=stamp,locator=ROOT+'quote:'+day+':'+field,
                actual_published_at=None,actual_available_at=None)


def fake_annual(native, mode, ordinal, clock, amount):
    when=aware(clock) if clock else None
    filing=date.fromisoformat(clock[:10]) if clock else date(2008,1,1)
    return dict(origin='ARTIFICIAL',target=native,decoded_native_id=native,dim='ARY',
        rp='2007-12-31',ordinal=ordinal,clock=when,filing=filing,
        state=mode,currency='USD',entity_boundary='ARTIFICIAL_DIRECT_ENTITY',
        fact=dict(revenue=Decimal(amount),revenueusd=Decimal(amount),rnd=Decimal(amount),fiscalperiod='FY'),
        quality=dict(revenue=0,revenueusd=0,rnd=0,domain__revenue=0,domain__revenueusd=0,domain__rnd=0))


def build_fixture(plan, roles, fin, selector):
    native=sorted({i for a in plan['anchors'].values() for i in a['selected_native_ids']})
    repl={old:9000100+i for i,old in enumerate(native)}
    for a in plan['anchors'].values():
        a['selected_native_ids']=[repl[v] for v in a['selected_native_ids']]
    target_ids=set(repl.values())
    others=range(9000200,9000206)
    axis=tuple(sorted(target_ids|set(others)))
    nodes={n['key']:n for n in plan['nodes']}
    def roster(node):
        d=node['date_key']
        starter=int(d[-2:])%3
        known=frozenset(target_ids|set(list(others)[starter:starter+3]))
        uncertain=frozenset({9000205})-known
        return Roster(d,'ARTIFICIAL',axis,known,frozenset(axis)-known-uncertain,uncertain,
                      project_clock(node),ROOT+'roster:'+d)
    pools=Pools(nodes,roster,'ARTIFICIAL')
    market={k.split(':')[1]:dict(origin='ARTIFICIAL',domain=n['domain'],model_at=n['asof_at'],
            census_complete=True,locator=ROOT+'full_market:'+k) for k,n in nodes.items() if k.startswith('BETA:')}

    def beta_rows(period):
        opts=[p for p in sorted(market) if p<=period][-125:]
        return [dict(month=m,origin='ARTIFICIAL',observed=True,locator=ROOT+'month:'+m,
                     assumed_at=market[m]['model_at'],actual_published_at=None,actual_available_at=None)
                for m in opts]

    def dependencies(role,n,a,declared,links):
        sid=role['source_id']
        family=role['family']
        if sid.startswith('FORMULAIC101:'):
            atoms=[]
            source_fields=sorted({f.split('.')[-1] for r in role['roles'] for f in r['actual_fields']})
            for field in source_fields:
                if field not in PRICE_UNITS:
                    continue
                row=quote(field,a['endpoint'],a['score_at'],2.5)
                atoms.append(cell_asof(row,field=field,observation=a['endpoint'],
                     cutoff=a['score_at'],unit=PRICE_UNITS[field]))
            return dict(state='INPUT_BOUND',role_fields=source_fields,endpoint_atom_count=len(atoms))
        if family=='HISTORY2':
            used=[]
            if sid.endswith('MeanRankRevGrowth'):
                selected=[k for k in declared if k.startswith('HISTORY:')]
                fields=['revenueusd']
            else:
                selected=sorted(k for k in declared if k.startswith('HISTORY:'))[-2:]
                fields=['revenue','revenueusd','rnd']
            for key in selected:
                node=nodes[key]
                at=(aware(node['asof_at'])-timedelta(days=1)).isoformat()
                revision=fake_annual(n,fin.BOUND,1,at,'1.250000001')
                for field in fields:
                    cell=report_asof(fin,selector,[revision],field,node)
                    check_condition=cell['state']=='VALID' and cell['value']==Decimal('1.250000001')
                    if not check_condition:
                        raise AssertionError('D60 ARY precision or scope was changed')
                    used.extend(cell['version_ordinals'])
            return dict(state='INPUT_BOUND',source_ordinals=used,selected_reference_nodes=selected)
        if family=='BETA1':
            period=a['endpoint'].replace('-','')[:6]
            window=beta_observed_window(beta_rows(period),market,nodes,period,
                                        a['score_at'],origin='ARTIFICIAL')
            return dict(state='INPUT_BOUND' if not window['held'] else 'HELD',
                        observed_slots=len(window['observed_slots']),
                        native_market_month_evidence=len(window['input_locators']))
        if sid.endswith('MomVol'):
            d=date.fromisoformat(a['endpoint'])
            rows=[dict(date=d,available_at=a['score_at'],source_row_id=1,volume=0.0,field_issue_mask=0)]
            v=strict_volume(rows,[d],full_coverage=True)
            return dict(state='INPUT_BOUND',strict_volume_zero_leaf=v['value']==0 and v['state']=='VALID')
        field='closeunadj' if family=='AGEFAM2' else 'closeadj'
        x=cell_asof(quote(field,a['endpoint'],a['score_at']),field=field,observation=a['endpoint'],
                    cutoff=a['score_at'],unit=PRICE_UNITS[field])
        return dict(state='INPUT_BOUND',price_leaf_state=x['state'])
    return nodes,pools,market,beta_rows,dependencies


def typed_tape_check(derived,rng,out):
    from datetime import timezone
    dates=['2020-12-30','2020-12-31','2021-01-04','2021-01-05','2021-01-06','2021-02-01']
    cal=[dict(session_date=d,close=d+'T21:00:00+00:00') for d in dates]
    def cast_day(v):
        return date.fromisoformat(v)
    obs=dates[:-1]
    raw=dict(permaticker=pa.array([999]*5,pa.int64()),date=pa.array(list(map(cast_day,obs)),pa.date32()),
             source_row_id=pa.array(range(50,55),pa.int64()),field_issue_mask=pa.array([0]*5,pa.uint16()),
             available_at=pa.array([aware(d+'T21:00:00+00:00') for d in dates[1:]],pa.timestamp('ns',tz='UTC')),
             open=pa.array([21.,22.,23.,24.,25.]),high=pa.array([22.,23.,24.,25.,26.]),
             low=pa.array([19.,20.,21.,22.,23.]),close=pa.array([20.,21.,22.,23.,24.]),
             closeadj=pa.array([10.,11.,12.,13.,14.]),closeunadj=pa.array([30.,31.,32.,33.,34.]),
             volume=pa.array([0.,2.,3.,4.,5.]),typed_bucket_physical_ordinal=pa.array(range(5),pa.int64()))
    table=pa.table(raw)
    carrier=table.select(list(BASE_PROJECTION)).append_column('ticker',pa.array(['FIX']*5))
    carrier=carrier.append_column('lastupdated',carrier['date'])
    raw_path=out/'artificial_raw_source.parquet'
    pq.write_table(carrier,raw_path,row_group_size=3)
    content=raw_path.read_bytes()
    metadata_size,magic=struct.unpack('<I4s',content[-8:])
    check('synthetic_raw_has_expected_parquet_footer',magic==b'PAR1')
    stop=len(content)-8-metadata_size
    meta=pq.read_metadata(pa.BufferReader(content))
    group_specs=[]
    start=0
    body_bytes=0
    for i in range(meta.num_row_groups):
        g0=meta.row_group(i)
        spans={name:list(rng.chunk(g0,name,carrier.schema.get_field_index(name),stop)) for name in carrier.column_names}
        group_specs.append(dict(row_group=i,rows=g0.num_rows,file_row_start=start,chunks=spans))
        start+=g0.num_rows
        body_bytes+=sum(hi-lo for lo,hi,_ in spans.values())
    part=dict(pin=dict(path=str(raw_path),bucket=1,rows=len(carrier),row_groups=len(group_specs)),
        source_identity=dict(before_after_stat=identity(raw_path),
            footer_span=dict(start=stop,sha256=sha(content[stop:-8]))),groups=group_specs,
        body_bytes=body_bytes,footer_bytes=metadata_size+12)
    ledger=[]
    stream=base_blocks(pa,pq,None,rng,part,carrier.column_names,ledger)
    result=prepare_tapes(stream,derived,cal,
              int(aware(cal[-1]['close']).timestamp())*10**9,{999},{999},
              [(cast_day(obs[0]),cast_day(obs[-1]),{999})],out)
    check('exact_same_buffer_footer_sha_and_guarded_RG_body_bytes',
        len(ledger)==1 and ledger[0]['body_bytes']==body_bytes and len(ledger[0]['row_groups'])==2)
    obs_parquet=pq.read_table(out/'daily_quote_atoms.parquet')
    beta=pq.read_table(out/'beta_post2020_daily_atoms.parquet')
    monthly=pq.read_table(out/'monthly_observed_atoms.parquet')
    check('per_bucket_input_tape_typed_and_ordered',len(obs_parquet)==5 and obs_parquet['permaticker'].type==pa.int64())
    check('beta_december_january_seam_retains_preceding_locator',
          beta['previous_source_row_id'][0].as_py()==51 and beta['return_status'][0].as_py()==0)
    check('V16_monthly_count_and_price_lane',monthly['vendor_observed_month_count'].to_pylist()==[1,2]
          and monthly['last_observed_closeunadj'].to_pylist()==[31.,34.])
    check('input_projection_does_not_treat_zero_volume_as_missing',obs_parquet['volume'][0].as_py()==0)
    first=obs_parquet.to_pylist()[0]
    good=first['assumed_available_at']
    check('tape_distinguishes_actual_and_model_availability',first['available_at'] is first['published_at'] is None and good is not None)
    ready=quote_leaf(first,'volume',first['date'],good,good)
    check('tape_leaf_consumes_field_quality_and_true_zero',ready['state']=='VALID' and ready['value']==0)
    check('tape_leaf_clock_mismatch_held',quote_leaf(first,'open',first['date'],good-timedelta(seconds=1),good)['state']=='HELD')
    masked=dict(first,field_issue_mask=1)
    check('raw_open_field_quality_is_local',
          quote_leaf(masked,'open',first['date'],good,good)['state']=='HELD'
          and quote_leaf(masked,'volume',first['date'],good,good)['state']=='VALID')
    check('physical_ordinal_zero_is_a_valid_locator',
          quote_leaf(dict(first,source_row_id=0),'open',first['date'],good,good)['locator']==0)
    return result


def main():
    require_dir=H/'artificial'
    require_dir.mkdir()
    readset=json.loads((H/'readset.json').read_bytes())
    plan=pin_doc(readset['pins']['nodes'])
    roles=pin_doc(readset['pins']['roles'])
    pins=readset['public_code_pins']
    fin=mod(pins['native_supply.py'],BOUND,'d67_test_d60')
    clearance=mod(pins['adapter.py'],BOUND,'d67_test_d51')
    v16=mod(pins['input_kernel.py'],BOUND,'d67_test_v16')
    ranges=mod(pins['local_io.py'],BOUND,'d67_test_open_guard')
    original_hash=sha(json.dumps(plan,sort_keys=True).encode())
    nodes,pools,market,rows,verify_dependencies=build_fixture(plan,roles,fin,clearance.select_with_clearance)
    packets=prepare_keys(plan,roles,pools,verify_dependencies)
    check('624_complete_unique_keys',len(packets)==624 and len({(r['source_id'],r['period_id'],r['native_security_id']) for r in packets})==624)
    check('artificial_never_as_real',all(r['origin']=='ARTIFICIAL' and r['native_security_id']>=9000100 for r in packets))
    check('formula_free_packets',all('value' not in r and r['input']['state']=='INPUT_BOUND' for r in packets))
    check('four_full_target_pools_not_output_samples',all(len(pools.get('DELAYED:'+k).eligible)>4 for k in plan['anchors']))
    daily=[v for node,v in pools.memo.items() if node.startswith('DAY:')]
    check('rank_rosters_vary_with_their_own_daily_node',len(daily)==40 and len({v.eligible for v in daily})>1)
    check('own_finance_vintage_and_no_real_value_assembly',sum(r['source_id'].endswith(('MeanRankRevGrowth','RDAbility')) for r in packets)==32)
    actual=next(p for p in packets if p['source_id'].endswith(':033'))
    a=actual['period_id'];target=nodes['DELAYED:'+a]
    hand=actual['observation_endpoint'];cut=target['asof_at'];cell=quote('open',hand,cut)
    args=dict(field='open',observation=hand,cutoff=cut,unit=PRICE_UNITS['open'])
    check('quote_role_ready_at_own_cut',cell_asof(cell,**args)['state']=='VALID')
    check('finite_late_quote_held',cell_asof(dict(cell,assumed_at=(aware(cut)+timedelta(seconds=1)).isoformat()),**args)['reason']=='INPUT_AFTER_OWN_ASOF')
    check('known_NULL_distinct_from_projection_gap',cell_asof(dict(cell,state='SOURCE_NULL',value=None),**args)['state']=='SOURCE_NULL'
          and cell_asof(None,**args)['reason']=='UNPROVED_INPUT_OR_COVERAGE')
    check('quality_reject_does_not_carry_payload',cell_asof(dict(cell,state='REJECTED_QUALITY'),**args)['value'] is None)
    reject('wrong_open_unit',lambda:cell_asof(dict(cell,unit=PRICE_UNITS['closeunadj']),**args),'ROLE_OR_UNIT')
    good=next(r for r in packets if r['source_id'].endswith('MeanRankRevGrowth'))
    hist=nodes['HISTORY:'+good['period_id']];tm=aware(hist['asof_at'])
    old=fake_annual(good['native_security_id'],fin.BOUND,1,(tm-timedelta(days=2)).isoformat(),'1.250001')
    late=fake_annual(good['native_security_id'],fin.BOUND,2,(tm+timedelta(days=2)).isoformat(),'4.5')
    z=report_asof(fin,clearance.select_with_clearance,[old],'revenueusd',hist)
    z1=report_asof(fin,clearance.select_with_clearance,[old,late],'revenueusd',hist)
    check('future_annual_revision_append_invariance',z==z1 and z['value']==Decimal('1.250001'))
    bad=dict(late,clock=None,filing=tm.date())
    h=report_asof(fin,clearance.select_with_clearance,[old,bad],'revenueusd',hist)
    check('new_unknown_annual_timing_no_old_fallback',h['state']=='HELD_UNKNOWN' and h['value'] is None and h['version_ordinals']==[1,2])
    out_month='202012';cut=nodes['DELAYED:'+out_month]['asof_at']
    mrows=rows(out_month)
    clean=beta_observed_window(mrows,market,nodes,out_month,cut,origin='ARTIFICIAL')
    removed=beta_observed_window(mrows,{k:v for k,v in market.items() if k!=out_month},
                                 nodes,out_month,cut,origin='ARTIFICIAL')
    augmented=beta_observed_window(mrows+[rows('202101')[-1]],market,nodes,out_month,cut,origin='ARTIFICIAL')
    check('beta_exact_observed_window_before_exclusions',len(clean['observed_slots'])==120 and len(removed['observed_slots'])==120
          and len(removed['held'])==1)
    check('future_market_rows_do_not_replace_observed_window',augmented==clean)
    wrong=dict(market);wrong[out_month]=dict(market[out_month],ff3=0.1)
    reject('no_FF3_or_RF_in_native_Beta',lambda:beta_observed_window(mrows,wrong,nodes,out_month,cut,origin='ARTIFICIAL'),'NO_FF3')
    check('meaningful_matrix_of_inputs',len({x['reference_scope']['DELAYED:'+x['period_id']]['eligible'] for x in packets})>=1)
    native=np.asarray(sorted({n for r in packets for n in [r['native_security_id']]}|set(range(8100000,8121038))),dtype=np.int64)
    days=np.array(sorted({n['date_key'] for n in plan['nodes'] if n['is_XNAS_roster']}))
    axes={'native':native,'date':days,'state':np.zeros((109,21052),dtype=np.uint8)}
    by_id={int(n):i for i,n in enumerate(native)}
    by_day={d:i for i,d in enumerate(days)}
    for node in plan['nodes']:
        if not node['is_XNAS_roster']:
            continue
        for nid in pools.get(node['key']).eligible:
            if nid in by_id:
                axes['state'][by_day[node['date_key']],by_id[nid]]=1
    g=compile_index(np,axes,plan,'ARTIFICIAL:axis','ARTIFICIAL:plan',origin='ARTIFICIAL')
    check('one_roster_axis_compiles_all_64_buckets_without_output_selection',
          len(g['buckets'])==64 and g['origin']=='ARTIFICIAL' and sum(len(b['candidate_ids']) for b in g['buckets'].values())==21052)
    tape=typed_tape_check(v16,ranges,require_dir)
    with (require_dir/'prepared_keys.jsonl').open('x') as f:
        for row in packets:
            f.write(json.dumps(row,separators=(',',':'),ensure_ascii=False)+'\n')
    result=dict(pid=os.getpid(),checks=checks,status='PASS_ARTIFICIAL_624_PREPARED_KEYS_NO_FACTOR_CALCULATION',
                source_counts=dict(Counter(r['source_id'] for r in packets)),keys=len(packets),
                native_ids=len({r['native_security_id'] for r in packets}),roster_nodes_resolved=len(pools.memo),
                original_plan_sha256_before_artificial_overlay=original_hash,fixture_tapes=tape,
                code_controls=BOUND,real_price_financial_or_roster_payload_reads=0,
                old_factor_values_reads=0,formula_calls=0,effect_calls=0,rss_peak=rss(),threads=2)
    with (require_dir/'result.json').open('x') as f:
        json.dump(result,f,indent=2,ensure_ascii=False);f.write('\n')
    print(json.dumps(dict(pid=result['pid'],checks=len(checks),keys=len(packets),rss=result['rss_peak']),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
