"""Exercise the proposed native-shape bridge using only generated observations."""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
import json
import math
import os
import resource
import sys
from time import monotonic
import traceback

import pyarrow as pa
import price_native as m

H = Path(__file__).resolve().parent
PROJECT_DATA = H.parents[2]
receipts, checks = {}, []
MANIFEST_DIRS = {
    m.A62, m.B52, *(m.N / n for n in (
        'C_REAL价格265共享接入_v44', 'C_有限窗口135共享上下文_v39',
        'C_蜡烛61共享上下文_v41', 'B_递归77共享上下文_v28', 'B_最终计算组合入口候选_v46',
        'B_正式范围八类最小适配审计_v47', 'D_REAL统一计算入口_v46', 'C_横截面时序组合计算_v2',
    )),
}
inputs = set()


def readable(p):
    if p.is_relative_to(H):
        return p.name in {'price_native.py', 'open_projection_plan.json', 'test_native.py'}
    if p.name == 'delivery_manifest.json' and p.parent in MANIFEST_DIRS:
        return True
    if p == m.A62 / 'scoped.py':
        return True
    if p.name in {'dependency_windows.json','artificial_outputs.json'} or p.suffix in {'.parquet','.npz','.zip','.gz'}:
        return False
    return p in inputs


def audit(event, args):
    if event not in ('open', 'ctypes.dlopen') or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    p = Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(PROJECT_DATA) or not p.is_file():
        return
    if event == 'open' and args[1] is not None and not any(c in args[1] for c in 'r+'):
        return
    if not readable(p):
        raise AssertionError(f'UNEXPECTED_PROJECT_INPUT:{p}')
    record = receipts.setdefault(str(p), {'bytes':p.stat().st_size,'opens':0,'mapped':0})
    record['opens' if event == 'open' else 'mapped'] += 1


def verify(name, ok):
    if not ok:
        raise AssertionError(name)
    checks.append(name)


def reject(name, callback, reason):
    try:
        callback()
    except ValueError as e:
        verify(name, reason in str(e))
    else:
        raise AssertionError(name + ': expected ValueError')


def fixture(last=date(2018,4,13)):
    first = date(2017,1,2)
    ds = [first+timedelta(days=i) for i in range((last-first).days+4)
          if (first+timedelta(days=i)).weekday()<5]
    ds = ds[:ds.index(last)+2]
    ts = [datetime.combine(d,time(21),timezone.utc).isoformat() for d in ds]
    cal = [dict(date=d.isoformat(),close_at=ts[i],ready_at=ts[i+1]) for i,d in enumerate(ds[:-1])]
    obs, op = {}, {}
    pid = 999999001
    sid = f'SHARADAR:{pid}'
    for i,c in enumerate(cal):
        d = date.fromisoformat(c['date'])
        close=41.0+i*.125+((i*13)%23)*.25
        opening=close+(i%5-2)*.125
        values=dict(close=close,high=max(close,opening)+1.125,low=min(close,opening)-.875,
                    volume=float(120+i*5+i%11) if i%23 else 0.0,
                    closeadj=close*1.125,closeunadj=close*.875)
        ord0=101_000+i
        op[pid,d,ord0]=opening
        obs[d]=dict(origin=m.FIXTURE, security_id=sid,date=d.isoformat(),present=True,
                    values=values,quality=dict.fromkeys(values,True),observed_null=[],field_issue_mask=0,
                    assumed_available_at=c['ready_at'],actual_published_at=None,actual_available_at=None,
                    locator=f'SYNTHETIC_A61:P:17:{i}:{ord0}')
    return pid,cal,obs,op


def provenance():
    return dict(origin=m.FIXTURE,snapshot='B54_FIXTURE_NATIVE_NONCONSTANT',calendar_id='B54_FIXTURE_WEEKDAYS',
                open_projection_sha='0'*64,base_supply_sha='1'*64)


def scope(pid,cal,*days):
    by_d={r['date']:r for r in cal}
    return [dict(period_id=d,observation_endpoint=d,signal_at=by_d[d]['ready_at'],output_ids=[f'SHARADAR:{pid}']) for d in days]


def run():
    api=m.NativeAPI(m.FIXTURE,on_public_pins=lambda pins:inputs.update(pins))
    sc=m.plan_scope(api)
    verify('exact_A60_expected_5056_keys_265_sources_316_components', len(sc['keys'])==5056 and sc['components']==316 and sc['source_count']==265)
    by_native=m.scheduled_natives(api)
    verify('14_unique_16_assignments_and_ALXN_month_only',len(by_native)==14 and 197642 not in by_native and sum(map(len,by_native.values()))==16)
    real_metadata=by_native[107345]
    m.assert_real_schedule(by_native,'SHARADAR:107345',real_metadata[::-1])
    verify('REAL_metadata_only_exact_two_anchor_schedule_order_independent',len(real_metadata)==2)
    reject('REAL_metadata_crossing_other_target_rejected',lambda:m.assert_real_schedule(by_native,'SHARADAR:197642',real_metadata),'REAL_PRICE_PILOT_EXACT')
    bad=deepcopy(real_metadata)
    bad[0]['signal_at']='2021-01-05T21:00:00+00:00'
    reject('REAL_metadata_different_clock_rejected',lambda:m.assert_real_schedule(by_native,'SHARADAR:107345',bad),'REAL_PRICE_PILOT_EXACT')
    reject('REAL_metadata_partial_assignment_rejected',lambda:m.assert_real_schedule(by_native,'SHARADAR:107345',real_metadata[:1]),'REAL_PRICE_PILOT_EXACT')
    pid,cal,obs,opens=fixture()
    p=api.prepare(pid,cal,obs,opens,provenance=provenance())
    d0,d1='2017-12-29','2018-03-30'
    qs=scope(pid,cal,d0,d1)
    rows=api.calculate(p,qs)
    verify('full_ARTIFICIAL_NATIVE_SHAPE_265_all_routes_two_anchors',
           len(rows)==632 and len({(r['source_id'],r['period_id'],r['component_id']) for r in rows})==632)
    verify('output_origin_actual_clock_and_types',
           all(r['origin']==m.FIXTURE and r['native_security_id']==pid and r['score'] is None
               and r['actual_published_at'] is None and r['actual_available_at'] is None
               and (type(r['raw']) is (int if r['scalar_kind']=='integer' else float)
                    if r['status']=='FINITE' else r['raw'] is None)
               and (r['latest_input_available_at'] is None or
                    api.engine.finite.CLOCK(r['latest_input_available_at'])<=api.engine.finite.CLOCK(r['signal_available_at'])) for r in rows))
    def row(s,d=d1):
        return next(r for r in rows if r['source_id']==s and r['period_id']==d)
    i=p.index[d1];dd=date.fromisoformat(d1);opkey=next(k for k in opens if k[1]==dd)
    close=obs[dd]['values']['close']
    verify('KMID_uses_real_open_role_literal_fixture',math.isclose(row('QLIB::KMID')['raw'],(close-opens[opkey])/opens[opkey],abs_tol=1e-15))
    verify('source_locator_preserves_RG_offset_ordinal_open',
           f'B54_FIXTURE:P:17:{i}:{opkey[2]}:open' in row('QLIB::KMID')['dependency_locators'])
    verify('registered_RSI_seed_and_preseed_NULL',
           row('TALIB::RSI',d0)['reason_codes']==['BEFORE_REGISTERED_SEED']
           and row('TALIB::RSI')['status']=='FINITE' and row('TALIB::RSI')['seed_identity']['seed_date']=='2018-01-02')
    verify('1997_STC_seed_not_rebased_to_fixture_or_2010',
           api.engine.seeds['TALIB::STC']=='1997-12-31' and row('TALIB::STC')['status']=='HELD'
           and row('TALIB::STC')['reason_codes']==['DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX'])
    verify('three_price_bases_do_not_alias',len({api.units[k] for k in ['close','closeadj','closeunadj']})==3
           and p.context.rows[(f'SHARADAR:{pid}',i)]['fields']['closeunadj']['value']==.875*close)
    zero=p.context.rows[(f'SHARADAR:{pid}',0)]['fields']['volume']
    verify('valid_source_zero_is_not_null',zero['value']==0.0 and zero['state']=='VALID')
    selected=['TALIB::SMA','QLIB::KMID','TALIB::RSI','TALIB::CDLHIKKAKE','FORMULAIC101:012']
    def evaluate(o=obs,x=opens,q=qs[1:]):
        return {r['source_id']:r for r in api.calculate(api.prepare(pid,cal,o,x,provenance=provenance()),q,selected)}
    altered=dict(opens);del altered[opkey]
    rr=evaluate(x=altered)
    verify('missing_open_delta_only_holds_dependent_route',rr['QLIB::KMID']['status']=='HELD' and rr['TALIB::SMA']['status']=='FINITE')
    verify('missing_open_delta_typed_reason','UNKNOWN_QUALITY:open' in rr['QLIB::KMID']['reason_codes'])
    altered=dict(opens);altered[opkey]=None
    verify('explicit_original_open_null_is_source_null',evaluate(x=altered)['QLIB::KMID']['status']=='SOURCE_NULL')
    altered=dict(opens);altered[opkey]=float('nan')
    verify('explicit_nonfinite_open_is_known_invalid',evaluate(x=altered)['QLIB::KMID']['status']=='SOURCE_NULL')
    altered=dict(opens);altered[opkey]=0.0
    verify('price_domain_zero_open_is_known_invalid',evaluate(x=altered)['QLIB::KMID']['status']=='SOURCE_NULL')
    obs_mask=deepcopy(obs);obs_mask[dd]['field_issue_mask']=1
    rr=evaluate(o=obs_mask)
    verify('open_bit0_local_scope',rr['QLIB::KMID']['status']=='SOURCE_NULL' and rr['TALIB::SMA']['status']=='FINITE')
    abs_o=dict(obs);del abs_o[dd]
    abs_x=dict(opens);del abs_x[opkey]
    rr=evaluate(o=abs_o,x=abs_x)
    verify('missing_grid_session_is_explicit_and_not_time_compressed',rr['QLIB::KMID']['status']=='SOURCE_NULL' and rr['TALIB::SMA']['status']=='SOURCE_NULL')
    late=deepcopy(obs);later=(datetime.fromisoformat(obs[dd]['assumed_available_at'])+timedelta(hours=1)).isoformat()
    late[dd]['assumed_available_at']=later
    rr=evaluate(o=late)
    verify('same_loaded_row_rechecked_at_each_anchor_original_asof',
           rr['QLIB::KMID']['status']=='HELD' and any(x.startswith('DEPENDENCY_CLOCK_REJECT') for x in rr['QLIB::KMID']['reason_codes']))
    later_q=[dict(qs[1],signal_at=later)]
    verify('source_row_is_eligible_only_after_its_assumed_clock',evaluate(o=late,q=later_q)['QLIB::KMID']['latest_input_available_at']==later)
    early=deepcopy(obs);early[dd]['assumed_available_at']=cal[i]['close_at']
    reject('observed_assumed_clock_before_model_rejected',lambda: evaluate(o=early),'NATIVE_ASSUMED_CLOCK_PRECEDES_SESSION_MODEL')
    reject('signal_before_calendar_model_rejected',lambda: evaluate(q=[dict(qs[1],signal_at=cal[i]['close_at'])]),'Decision clock precedes')
    wrong={**opens,(pid,dd,opkey[2]+1):opens[opkey]}
    reject('wrong_physical_locator_never_joins',lambda: evaluate(x=wrong),'OPEN_FROM_DIFFERENT_NATIVE_DATE_OR_ORDINAL')
    bad=deepcopy(obs);bad[dd]['origin']=m.REAL
    reject('fixture_constructor_does_not_accept_REAL_marked_cells',lambda: evaluate(o=bad),'EXACT_NATIVE_ROW_AND_ACTUAL_NULL')
    bad=deepcopy(obs);bad[dd]['actual_available_at']=cal[i]['close_at']
    reject('actual_availability_never_invented',lambda: evaluate(o=bad),'EXACT_NATIVE_ROW_AND_ACTUAL_NULL')
    different=api.prepare(pid,cal,obs,opens,provenance=dict(provenance(),open_projection_sha='3'*64))
    verify('provenance_pin_changes_scope_hash_even_if_all_values_match',p.input_hash!=different.input_hash and p.prepared_hash!=different.prepared_hash)
    x=pa.table({'permaticker':pa.array([pid],type=pa.int64()),'date':pa.array([dd],type=pa.date32()),
                'source_row_id':pa.array([opkey[2]],type=pa.int64()),'open':pa.array([None],type=pa.float64())})
    verify('narrow_open_canonical_schema_preserves_original_null',m.open_index(x,{pid})=={opkey:None})
    reject('duplicate_source_rows_not_deduplicated',lambda:m.open_index(pa.concat_tables([x,x]),{pid}),'OPEN_DUPLICATE')
    reject('int64_native_required',lambda:m.open_index(x.set_column(0,'permaticker',pa.array([pid],type=pa.int32())),{pid}),'EXACT_NARROW')
    xx=pa.concat_tables([x,x])
    verify('open_digest_is_chunk_independent',m.open_content_sha(xx)==m.open_content_sha(xx.combine_chunks())
           and m.open_content_sha(x)!=m.open_content_sha(xx))
    short_cal=cal[:i+1]
    short_obs={d:r for d,r in obs.items() if d<=dd}
    short_op={k:v for k,v in opens.items() if k[1]<=dd}
    short=api.prepare(pid,short_cal,short_obs,short_op,provenance=provenance())
    stable_keys=('raw','status','reason_codes','scalar_kind','dependency_locators','latest_input_available_at')
    def stable(rs):
        return {(r['source_id'],r['period_id'],r['component_id']):tuple(r.get(k) for k in stable_keys) for r in rs}
    history=api.calculate(p,qs,selected)
    verify('future_append_keeps_both_anchors_including_confirmation_history',
           p.input_hash!=short.input_hash and stable(history)==stable(api.calculate(short,qs,selected)))
    verify('descending_and_separate_anchor_order_equal',stable(history)==stable(api.calculate(p,qs[::-1],selected))
           ==stable([r for q in qs for r in api.calculate(p,[q],selected)]))
    observed_ordinals={k[2]:k[1].isoformat() for k in opens}
    def only_prefix_locators(rr):
        for r in rr:
            for l in r['dependency_locators']:
                if l.startswith('B54_FIXTURE:P:'):
                    if observed_ordinals[int(l.split(':')[4])] > r['observation_endpoint']:
                        return False
        return True
    verify('whole_grid_emitted_no_future_or_confirmation_locators',only_prefix_locators(rows))
    verify('candle_integer_kind_retained',all(r['scalar_kind']=='integer' for r in rows if r['source_id'].startswith('TALIB::CDL')))
    return {'output_rows':len(rows),'status':dict(Counter(r['status'] for r in rows)),
            'representative_rows':[row(s) for s in selected],'public_pinned_reads':api.engine.public.reads}


if __name__=='__main__':
    dest=Path(sys.argv[1]);started=monotonic()
    sys.addaudithook(audit)
    error=None
    try:
        result=run()
        control=sum(r['bytes']*r['opens'] for r in receipts.values())
        verify('control_bytes_at_most_64MiB',control<=64*2**20)
    except BaseException:
        result={}
        error=traceback.format_exc()
    receipt=dict(state='PASS_ARTIFICIAL_NATIVE_SHAPE_CODE_ONLY' if error is None else 'FAILED',
                 pid=os.getpid(),elapsed_seconds=monotonic()-started,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                 checks=checks,public_project_input_bytes=sum(r['bytes']*r['opens'] for r in receipts.values()),
                 observed_input_audit=receipts,real_data_body_reads=0,effectiveness_runs=0,error=error,**result)
    dest.write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
    if error:
        raise SystemExit(error)
    print(json.dumps({k:receipt[k] for k in ('state','pid','output_rows','status','elapsed_seconds','peak_rss_bytes','public_project_input_bytes')},ensure_ascii=False))
