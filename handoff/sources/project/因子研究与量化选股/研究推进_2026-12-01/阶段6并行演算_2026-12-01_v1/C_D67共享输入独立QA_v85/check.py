"""D67 independent local inputs-only verification. No accepted real data bodies."""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import resource
import sys
import time
import traceback

H=Path(__file__).resolve().parent
D=H.parent/'D_剩余39共享输入适配_v67'
BOARD=H.parents[3]
EXPECTED='1d95439fd15be0005c92874fc79e3ff92b38a63865a24370e4920a6aab85c72e'
MIB=2**20
for name in ('OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','POLARS_MAX_THREADS'):
    os.environ[name]='2'
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc

pa.set_cpu_count(2)
pa.set_io_thread_count(2)
OUT=dict(checks={},findings={},api_reads=[],explicit_reads=[],denied_paths=[],stat_only=[])
FILES={}
SYNTH_PREFIX='ARTIFICIAL_C85'
METER={'control_logical_bytes':0}


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def checked(path,want=None):
    raw=path.read_bytes()
    result=dict(path=str(path),bytes=len(raw),sha256=digest(raw))
    if want:
        assert result['bytes']==want['bytes'] and result['sha256']==want['sha256'],path
    OUT['explicit_reads'].append(result)
    return raw


def check(name,ok,evidence=None,*,finding=False):
    row=dict(pass_=bool(ok),evidence=evidence)
    OUT['checks'][name]=row
    if not ok:
        if finding:
            OUT['findings'][name]=row
        else:
            raise AssertionError((name,evidence))


def reject(name,callback,expected):
    try:
        callback()
    except ValueError as e:
        check(name,expected in str(e),str(e))
    else:
        raise AssertionError(f'{name} accepted')


def validate_stat(p):
    path=Path(p['path'])
    s=path.stat()
    actual=[s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]
    OUT['stat_only'].append(dict(path=str(path),actual=actual))
    assert actual[2]==p['bytes'] and ('stat' not in p or actual==p['stat']),path


def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(BOARD) or p.is_relative_to(H) or '.venv-qlib' in p.parts or '.venv' in p.parts:
        return
    mode=args[2]
    if isinstance(mode,int) and mode&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
        OUT['denied_paths'].append(str(p))
        raise RuntimeError('write outside C85')
    if (p.suffix in {'.npz','.parquet','.zip','.csv','.gz','.duckdb','.npy'} or
            'dependency_windows' in p.name or 'old_answer' in p.name.lower()):
        OUT['denied_paths'].append(str(p))
        raise RuntimeError('forbidden body: '+str(p))
    s=p.stat().st_size
    METER['control_logical_bytes']+=s
    if METER['control_logical_bytes']>64*MIB:
        raise RuntimeError('64 MiB logical control cap')
    OUT['api_reads'].append(dict(path=str(p),logical_bytes=s))


def bindings():
    encoded=checked(D/'delivery_manifest.json')
    assert digest(encoded)==EXPECTED
    delivery=json.loads(encoded)
    assert len(delivery['members'])==26
    for rel,pin in delivery['members'].items():
        assert rel.startswith(('artificial/','artificial_stage1/')) or '/' not in rel,rel
        assert 'dependency_windows' not in rel
        FILES[rel]=checked(D/rel,pin)
        METER['control_logical_bytes']+=len(FILES[rel])
    METER['control_logical_bytes']+=len(encoded)
    check('26_frozen_members_and_29_author_checks_retained',
          len(json.loads(FILES['artificial/result.json'])['checks'])==29)
    return json.loads(FILES['readset.json']),json.loads(FILES['next_stage.json'])


def metadata(plan,nxt):
    check('frozen_metadata_next_step',
          nxt['readset']['sha256']==digest(FILES['readset.json']) and nxt['actual_bodies_read']==0)
    market=plan['stage1_market']
    check('14_column_body_projection_not_same_as_atomic_output',
          len(market['original_quote_columns'])==len(set(market['original_quote_columns']))==14 and
          set(market['original_quote_columns'])==
          {'ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at',
           'high','low','close','closeadj','closeunadj','volume','open'})
    check('original_quote_budget_and_scope_bound',len(market['original_quote_parts'])==63
          and {x['pin']['bucket'] for x in market['original_quote_parts']}==set(range(64))-{8}
          and sum(len(x['groups']) for x in market['original_quote_parts'])==718
          and sum(x['body_bytes'] for x in market['original_quote_parts'])==1525232845
          and sum(x['footer_bytes'] for x in market['original_quote_parts'])==1378863)
    for p in [plan['roster'],*market['bucket08_cache']]:
        validate_stat(p)
    receipt=json.loads(checked(Path(nxt['A73_B65_acceptance']['path']),nxt['A73_B65_acceptance']))
    OUT['A73_B65_input_acceptance_metadata']=receipt
    check('distinct_geometry_and_existing_bucket08_budgets',
          plan['roster']['bytes']==9909318 and len(market['bucket08_cache'])==13
          and sum(x['bytes'] for x in market['bucket08_cache'])==63320321
          and market['bucket08_original_reads']==0 and plan['counts']['bucket08_observations']==790079)
    hist=plan['stage2_history']
    check('History_open_scope_51_missing_18_overlap_only',
          len(hist['current_uncovered_history_months'])==51 and len(hist['only_candidate_overlap'])==18
          and set(hist['requested_numeric_fields'])=={'revenue','revenueusd','rnd'})
    check('Beta_full_native_ext_not_released_plan',
          plan['stage3_beta']['legacy_full_native']==16969 and plan['stage3_beta']['candidate_market_months']==337
          and plan['stage3_beta']['legacy_target_end']=='202012')
    return (json.loads(checked(Path(plan['pins'][k]['path']),plan['pins'][k])) for k in ('nodes','roles'))


def roster_checks(plan,roles,cr,s):
    periods=tuple(plan['anchors'])
    anchors=deepcopy(plan['anchors'])
    for i,row in enumerate(anchors.values()):
        row['selected_native_ids']=[8+64*(i*3+j) for j in range(4)]
    p=dict(plan,anchors=anchors)
    nodes={n['key']:n for n in p['nodes']}
    axis=np.arange(1,21053,dtype=np.int64)
    days=sorted({n['date_key'] for n in nodes.values() if n['is_XNAS_roster']})
    row_of={d:i for i,d in enumerate(days)}
    state=np.zeros((109,21052),np.uint8)
    rank_first,rank_last=sorted(n['date_key'] for n in nodes.values() if n['key'].startswith('DAY:'))[::39]
    for i,n in enumerate(n for n in nodes.values() if n['key'].startswith('DAY:')):
        state[row_of[n['date_key']],(6408 if i%2==0 else 6472)-1]=1
    for anchor in periods:
        t=nodes['DELAYED:'+anchor]
        state[row_of[t['date_key']],np.array(anchors[anchor]['selected_native_ids'])-1]=1
        state[row_of[t['date_key']],6600-1]=1
    state[row_of[rank_first],6664-1]=2
    state[row_of[rank_last],6664-1]=0
    axes=dict(native=axis,date=np.asarray(days),state=state)
    g=cr.compile_index(np,axes,p,'synthetic','synthetic',origin='ARTIFICIAL')
    q=g['buckets']['8']
    check('geometry_64_buckets_complete_candidate_axis_and_reference_not_target',
          len(g['buckets'])==64 and sum(len(b['candidate_ids']) for b in g['buckets'].values())==21052 and
          all(set(anchors[a]['selected_native_ids'])<set(q['monthly_reference_by_anchor'][a]) for a in periods))
    bounds=[set(t[2]) for t in q['daily_bounds']]
    check('non_target_reference_members_preserved_for_price_reads',any({6408,6472}<=x for x in bounds))
    extra_state=state.copy()
    extra_state[row_of[rank_first],6664-1]=0
    extra_state[row_of[rank_last],6664-1]=2
    g2=cr.compile_index(np,dict(axes,state=extra_state),p,'synthetic2','synthetic',origin='ARTIFICIAL')
    check('geometry_exposes_per_day_unknown_excluded_partition',
          g['buckets']!=g2['buckets'],{'same_selection_body':g['buckets']==g2['buckets'],
          'example_native':6664,'original_unknown_day':rank_first,'changed_unknown_day':rank_last},finding=True)
    check('geometry_bounds_have_role_not_output_schedule',
          len(q['daily_bounds'])==4 and {t[1] for t in q['daily_bounds']}=={a['endpoint'] for a in anchors.values()})

    ids=tuple(sorted({v for row in anchors.values() for v in row['selected_native_ids']}|{6408,6472,6600,6664,6728}))
    hist_gap=next(n['key'] for n in nodes.values() if n['key'].startswith('HISTORY:') and [
        e for e in p['edges'] if e['node']==n['key'] and e['use']=='HISTORICAL_RANK'])
    def provider(node):
        anchor=node['key'].split(':',1)[1]
        members=set(anchors[anchor]['selected_native_ids'])|{6600} if anchor in anchors and node['key'].startswith('DELAYED:') else {
            6408 if int(node['date_key'][-2:])%2==0 else 6472,6728}
        return s.Roster(node['date_key'],'ARTIFICIAL',ids,frozenset(members),
          frozenset(set(ids)-members-{6664}),frozenset({6664}),node['known_at_model'],
          f'{SYNTH_PREFIX}:{node["key"]}',node['key']!=hist_gap)
    pp=s.Pools(nodes,provider,'ARTIFICIAL')
    def binder(role,security,anchor,specific,links):
        return {'state':'INPUT_BOUND','certificate':'C85_ARTIFICIAL_EDGE_ONLY','reference_count':len(specific)}
    rows=s.prepare_keys(p,roles,pp,binder)
    expected={(a,x['source_id'],n) for a,v in anchors.items() for n in v['selected_native_ids'] for x in roles}
    got={(r['period_id'],r['source_id'],r['native_security_id']) for r in rows}
    check('actual_624_keys_input_only_and_alias_status',len(got)==len(rows)==len(expected)==624 and got==expected
          and all('raw' not in r and 'value' not in r and r['actual_published_at'] is r['actual_available_at'] is None for r in rows))
    daily=set()
    bad=[]
    for r in rows:
        for key,value in r['reference_scope'].items():
            node=nodes[key]
            if value['model_at']!=node['known_at_model'] or value['unknown']!=1:
                bad.append(key)
            if key.startswith('DAY:'):
                daily.add(key)
    check('all_daily_roster_uses_own_axis_clock_and_unknown_count',not bad and len(daily)==40 and
          all(s.aware(nodes[k]['known_at_model'])==s.aware(nodes[k]['asof_at']) for k in daily))
    held=[r for r in rows if r['input']['state']=='HELD']
    check('incomplete_selected_history_pool_holds_dependent_keys_and_not_all',1<=len(held)<len(rows) and
          all(r['input']['reason']=='REFERENCE_ROSTER_INPUT_GAP' for r in held),len(held))
    h0={**nodes['DAY:'+rank_first],'known_at_model':nodes['DAY:'+rank_last]['known_at_model']}
    wrong={**nodes,'DAY:'+rank_first:h0}
    reject('later_or_mismatched_reference_clock_rejects',
      lambda:s.Pools(wrong,lambda n:provider(nodes['DAY:'+rank_first]),'ARTIFICIAL').get('DAY:'+rank_first),
      'ROSTER_OWN_DATE_CLOCK_OR_ORIGIN')
    OUT['artificial_key_stats']=dict(keys=len(rows),states=Counter(r['input']['state'] for r in rows),anchor_count=len(periods))


def price_inputs(m,s,v16,temp):
    cal_dates=['2020-12-30','2020-12-31','2021-01-04','2021-01-05','2021-01-29','2021-02-01']
    clock=lambda d:datetime.fromisoformat(d+'T21:00:00+00:00')
    dates=[date.fromisoformat(x) for x in cal_dates[:-1]]
    cal=[dict(session_date=d,close=clock(d).isoformat()) for d in cal_dates]
    orig=[101,105,400,401,722]
    r={
        'permaticker':pa.array([72]*5,pa.int64()),'date':pa.array(dates,pa.date32()),
        'source_row_id':pa.array(orig,pa.int64()),'field_issue_mask':pa.array([0,8,0,16,0],pa.uint16()),
        'available_at':pa.array([clock(d) for d in cal_dates[1:]],pa.timestamp('ns',tz='UTC')),
        'closeadj':[20.,32.,48.,49.,64.],'closeunadj':[70.,80.,90.,91.,92.],
        'open':[14.,16.,18.,20.,22.],'high':[26.,27.,28.,29.,30.],
        'low':[11.,12.,13.,14.,15.],'close':[15.,17.,19.,21.,23.],
        'volume':[0.,3.,9.,11.,13.],'typed_bucket_physical_ordinal':pa.array([10,11,12,13,14],pa.int64())
    }
    source=pa.table(r)
    out=temp/'tapes'
    out.mkdir()
    blocklist=[source.slice(0,2),source.slice(2)]
    output=m.prepare_tapes(iter(blocklist),v16,cal,int(clock(cal_dates[-1]).timestamp())*10**9,
        {72},{72},[(dates[0],dates[-1],{72})],out)
    ta,ba,ma=(pq.read_table(out/name,use_threads=False) for name in (
        'daily_quote_atoms.parquet','beta_post2020_daily_atoms.parquet','monthly_observed_atoms.parquet'))
    vals=ta.to_pylist()
    check('separate_bit_exact_OHLC_adjusted_nominal_and_actual_vs_model_clock',
          len(ta.schema.names)==15 and len(vals)==5 and ta['available_at'].null_count==ta['published_at'].null_count==5
          and all(vals[i]['close']==r['close'][i] and vals[i]['closeadj']==r['closeadj'][i]
            and vals[i]['closeunadj']==r['closeunadj'][i] and vals[i]['source_row_id']==orig[i]
            and vals[i]['typed_bucket_physical_ordinal']==10+i and vals[i]['assumed_available_at']==r['available_at'][i].as_py()
            for i in range(5)))
    ba0=ba.to_pylist()[0]
    check('actual_V16_Dec_to_Jan_seam_uses_prior_adjusted_price_and_both_locators',
          ba0['date']==dates[2] and ba0['source_row_id']==400 and ba0['previous_source_row_id']==105
          and ba0['previous_typed_bucket_physical_ordinal']==11 and ba0['return_status']==0
          and ba0['price_index_return']==48/32-1,ba0)
    mo=ma.to_pylist()
    check('monthly_role_no_double_split_or_nominal_price_as_index',
          [x['last_observed_closeadj'] for x in mo]==[32,64]
          and [x['last_observed_closeunadj'] for x in mo]==[80,92]
          and mo[1]['monthly_price_index_return_last_observed']==64/32-1
          and mo[1]['endpoint_source_row_id']==722)
    at=vals[0]['assumed_available_at']
    check('zero_volume_valid_under_own_clock',s.quote_leaf(vals[0],'volume',dates[0],at,at)['value']==0)
    check('784_masks_volume_local_and_unrelated_close_bit_not_volume',
          s.PRICE_MASKS['volume']==784 and
          s.quote_leaf(vals[1],'volume',dates[1],clock(cal_dates[2]),clock(cal_dates[2]))['value']==3
          and s.quote_leaf(vals[1],'close',dates[1],clock(cal_dates[2]),clock(cal_dates[2]))['state']=='HELD'
          and s.quote_leaf(vals[3],'volume',dates[3],clock(cal_dates[4]),clock(cal_dates[4]))['state']=='HELD'
          and s.quote_leaf(vals[3],'close',dates[3],clock(cal_dates[4]),clock(cal_dates[4]))['value']==21)
    cutoff=at-timedelta(seconds=1)
    check('future_quote_held_no_masked_value_or_null_guess',
          s.quote_leaf(vals[0],'open',dates[0],at,cutoff)['reason']=='INPUT_AFTER_OWN_ASOF'
          and s.quote_leaf(None,'open',dates[0],at,at)['reason']=='UNPROVED_INPUT_OR_COVERAGE'
          and s.quote_leaf(dict(vals[0],open=None),'open',dates[0],at,at)['state']=='SOURCE_NULL')
    reject('unit_substitution_fails',lambda:s.cell_asof(
       s.quote_leaf(vals[0],'open',dates[0],at,at),field='open',observation=dates[0],cutoff=at,unit=s.PRICE_UNITS['closeunadj']),
       'ROLE_OR_UNIT_DRIFT')
    directly=s.strict_volume(vals[:2],dates[:2],full_coverage=True)
    adapted=[dict(r,available_at=r['assumed_available_at']) for r in vals[:2]]
    fitted=s.strict_volume(adapted,dates[:2],full_coverage=True)
    check('direct_tape_volume_uses_explicit_assumed_clock_without_relabel_adapter',
          directly['state']=='VALID',dict(direct_tape=directly,adapted_contract=fitted),finding=True)
    check('strict_volume_exact_zero_784_and_known_versus_unproved_coverage',
          fitted['value']==3.0 and fitted['state']=='VALID'
          and s.strict_volume(adapted,dates[:2],full_coverage=False)['state']=='HELD'
          and s.strict_volume([adapted[0]],dates[:2],full_coverage=True)['state']=='SOURCE_NULL'
          and s.strict_volume([dict(adapted[0],field_issue_mask=16)],dates[:1],full_coverage=True)['state']=='SOURCE_NULL')

    # A73-shaped buffer. Test cache-only read and transformation on owned synthetic data.
    bind_cache=temp/'fabricated_a73.parquet'
    forward={'native_security_id':'permaticker','assumed_available_at':'available_at',
             'carrier_physical_ordinal':'typed_bucket_physical_ordinal'}
    fabricated={}
    for c in m.CACHE_COLUMNS:
        fabricated[c]=pa.nulls(len(source),pa.timestamp('ns',tz='UTC')) if c in ('available_at','published_at') else source[forward.get(c,c)]
    pq.write_table(pa.table(fabricated),bind_cache)
    b=bind_cache.read_bytes()
    bound={'path':str(bind_cache),'bytes':len(b),'sha256':digest(b),'stat':m.identity(bind_cache)}
    ledger=[]
    tape,=m.cached_blocks(pa,pq,{'bucket08_cache':[bound]},ledger)
    check('fake_A73_same_buffer_once_exact_fields_clock_and_ordinals',
          len(ledger)==1 and ledger[0]['bytes']==len(b) and
          all(tape[col].equals(source[col]) for col in source.schema.names),[x['path'] for x in ledger])
    reject('two_cache_reads_same_local_path_refuse',lambda:m.read_bound(bound,ledger,'prepared'),'FILE_ONCE')
    reject('cache_stat_drift_fails_prebody',lambda:m.read_bound(dict(bound,bytes=len(b)+1),[],'prepared'),'FILE_PREOPEN_PIN')
    reject('cache_body_digest_mismatch_rejects',lambda:m.read_bound(dict(bound,sha256='f'*64),[],'prepared'),'FILE_CONTENT_PIN')
    OUT['synthetic_tape_schemas']={k:dict(rows=v['rows'],schema=v['schema']) for k,v in output['tapes'].items()}


def finance_checks(s,fin,d51):
    cut=datetime(2021,5,3,21,tzinfo=timezone.utc)
    native=72
    node={'key':'HISTORY:202104','asof_at':cut.isoformat()}
    def fact(i,filing,at,amount,target=native,decoded=native):
        return dict(origin='ARTIFICIAL',target=target,decoded_native_id=decoded,dim='ARY',
            rp='2019-12-31',ordinal=i,clock=at,filing=filing,state=fin.BOUND,currency='AUD',
            entity_boundary=SYNTH_PREFIX,fact=dict(revenueusd=Decimal(amount),revenue=Decimal('400.125'),
            rnd=Decimal('0.125'),fiscalperiod='FY'),quality=dict(revenue=0,revenueusd=0,rnd=0,
               domain__revenue=0,domain__revenueusd=0,domain__rnd=0))
    old=fact(101,date(2021,4,21),cut-timedelta(days=9),'11.000003')
    unknown=fact(102,date(2021,5,3),None,'12.000004')
    future=fact(103,date(2021,5,3),cut+timedelta(minutes=1),'999.999999')
    fetch=lambda q:s.report_asof(fin,d51.select_with_clearance,q,'revenueusd',node)
    a=fetch([old]);f=fetch([old,future]);u=fetch([old,unknown])
    check('actual_D60_D51_same_native_unknown_newer_vintage_holds_no_fallback',
          a==f and a['value']==Decimal('11.000003') and a['unit']=='OFFICIAL_USD_NO_SECOND_SCALING'
          and u['state']=='HELD_UNKNOWN' and u['value'] is None and u['version_ordinals']==[101,102]
          and u['actual_published_at'] is u['actual_available_at'] is None)
    check('missing_History_report_not_provider_null',fetch([])['state']=='CACHE_GAP')
    reject('D60_cross_native_report_cannot_substitute_latest',
           lambda:fetch([old,fact(104,date(2021,4,22),cut-timedelta(days=8),'20',decoded=136)]),
           'CROSS_NATIVE_FIELD_VERSION_INPUT')
    reject('History_lag_has_own_asof_at_or_before_rank',lambda:s.history_edge(node,
           dict(node,key='HISTORY:202004',asof_at=(cut+timedelta(seconds=1)).isoformat())),
           'HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF')


def beta_checks(s):
    labels=[f'{i//12:04}{i%12+1:02}' for i in range(2010*12,2021*12+1)]
    decision='2021-02-01T21:00:00+00:00'
    cap=labels[-1]
    rows=[]
    market={}
    nodes={}
    # All declared fixture times are no later than the target decision. One picked
    # month will have an incomplete market census and must stay in the 120 slots.
    for m in labels:
        clock=f'{m[:4]}-{m[4:]}-28T21:00:00+00:00'
        nodes['BETA:'+m]=dict(asof_at=clock)
        market[m]=dict(origin='ARTIFICIAL',domain='NATIVE_FULL_MARKET_REFERENCE_NOT_XNAS_FILTER',
                       census_complete=True,locator='SYNTHETIC_MARKET:'+m,model_at=clock)
        rows.append(dict(month=m,origin='ARTIFICIAL',observed=True,assumed_at=clock,locator='SYNTHETIC_MONTH:'+m))
    chosen=labels[-120:]
    bad=chosen[20]
    market[bad]=dict(market[bad],census_complete=False)
    actual=s.beta_observed_window(rows,market,nodes,cap,decision,origin='ARTIFICIAL')
    check('Beta_last_120_observation_before_pair_exclusions_no_earlier_replacement',
          actual['observed_slots']==chosen and len(actual['input_locators'])==119
          and actual['held']==[(bad,'NO_FULL_NATIVE_REFERENCE_CENSUS')]
          and '202012'in actual['observed_slots'] and '202101'in actual['observed_slots'])
    bad_ref=dict(market,**{cap:dict(market[cap],domain='XNAS_COMMON_NATIVE_V2_1')})
    reject('Beta_cannot_take_XNAS_or_RF_reference',
           lambda:s.beta_observed_window(rows,bad_ref,nodes,cap,decision,origin='ARTIFICIAL'),
           'BETA_NATIVE_DOMAIN_NO_FF3_OR_RF')
    later=deepcopy(rows)
    later[-1]['assumed_at']='2021-02-01T21:00:00+00:00'
    own=s.beta_observed_window(later,market,nodes,cap,decision,origin='ARTIFICIAL')
    check('Beta_own_month_clock_not_later_target_decision',
          (cap,'MARKET_OR_OBSERVATION_AFTER_OWN_ASOF') in own['held'])
    late=dict(rows[-1],month='202102')
    check('Beta_future_added_observation_invariant',s.beta_observed_window(
          rows+[late],market,nodes,cap,decision,origin='ARTIFICIAL')==actual)


def budget_checks(m,temp):
    d=temp/'limit'
    d.mkdir()
    target=d/'shard.parquet'
    old=m.CAP
    try:
        m.CAP=65536
        catalog={}
        reject('partial_output_does_not_publish_catalog_entry',
              lambda:m.parquet_shard(pa,pq,pa.table({'artificial':[1,2]}),target,catalog),'OUTPUT_CAP')
        check('cap_failure_retains_pending_shard_and_no_completed_artifact',
              target.with_suffix('.pending').exists() and not target.exists() and catalog=={})
    finally:
        m.CAP=old


def main(run):
    readset,nxt=bindings()
    plan,roles=metadata(readset,nxt)
    # Frozen producer controls and synthetic artifacts were inspected before the guard.
    # Deduplicate the measured pre-guard totals as the sum of actual explicit opens.
    METER['control_logical_bytes']=sum(v['bytes'] for v in OUT['explicit_reads'])
    sys.addaudithook(audit)
    sys.path.insert(0,str(D))
    import supply as s
    import market_prepare as m
    import compile_roster as cr
    ledger=[]
    pins=readset['public_code_pins']
    v16=m.mod(pins['input_kernel.py'],ledger,'_c85_v16')
    fin=m.mod(pins['native_supply.py'],ledger,'_c85_d60')
    d51=m.mod(pins['adapter.py'],ledger,'_c85_d51')
    scratch=H/('fixture_'+run)
    scratch.mkdir()
    roster_checks(plan,roles,cr,s)
    price_inputs(m,s,v16,scratch)
    finance_checks(s,fin,d51)
    beta_checks(s)
    budget_checks(m,scratch)
    OUT['module_controls']=ledger


if __name__=='__main__':
    start=time.monotonic()
    run=sys.argv[1] if len(sys.argv)>1 else 'run1'
    print(f'C85 START PID {os.getpid()}',flush=True)
    rc=1
    try:
        main(run)
        rc=2 if OUT['findings'] else 0
    except BaseException:
        OUT['error']=traceback.format_exc()
        print(OUT['error'],flush=True)
    finally:
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        if rss>1024*MIB:
            rc=2
        OUT.update(pid=os.getpid(),exit=rc,threads=2,elapsed=time.monotonic()-start,peak_rss_bytes=rss,
                   logical_control_bytes=METER['control_logical_bytes'],real_payload_reads=0,factor_calls=0,
                   effects=0)
        with (H/f'{run}_result.json').open('x') as f:
            json.dump(OUT,f,ensure_ascii=False,indent=2,default=str)
        print(f'C85 END PID {os.getpid()} exit {rc} checks {len(OUT["checks"])} findings {len(OUT["findings"])} RSS {rss}',flush=True)
    sys.exit(rc)
