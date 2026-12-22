"""Actual D46 calculate_real -> actual component -> actual normalize, artificial inputs only."""
from pathlib import Path
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from types import SimpleNamespace
import hashlib
import json
import os
import resource
import sys
from entry import load, H, N

actual_input_plan=json.loads((N/'B_D46真实供给工厂_v39/active_factory_plan.json').read_bytes())
forbidden={p['path']for f in actual_input_plan['families'].values()for p in f['inputs']}
attempts=[];public_events=[]
def audit(event,args):
    if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
        p=Path(os.fsdecode(args[0])).resolve()
        if str(p)in forbidden or p.name in ['dependency_windows.json','effective_outputs.json']or p.name.endswith('.jsonl.gz'):
            attempts.append(str(p));raise AssertionError('NO_REAL_INPUT_OR_OLD_ANSWER')
        if p.is_file()and p.is_relative_to(N)and not args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT):
            public_events.append(dict(path=str(p),full_open_upper=p.stat().st_size))
sys.addaudithook(audit)
oldpaths=sys.path[:];sentinels={k:SimpleNamespace(ambient=True)for k in ['support','family_adapters','history_facade','beta_facade']}
oldmods={k:sys.modules.get(k)for k in sentinels};sys.modules.update(sentinels)
api=load();checks=[]
def ck(ok,name):
    assert ok,name;checks.append(name)
ck(all(sys.modules[k]is v for k,v in sentinels.items())and sys.path==oldpaths,'load_alias_path_isolation')
base=json.loads(api.public[str(N/'D_REAL统一计算入口_v46/catalog.json')]);catalog=api.catalog()
ck(len(catalog['records'])==527,'source527_unchanged')
ck(all(base['records'][s]==catalog['records'][s]for s in base['records']if s not in api.month.sources),'other471_catalog_exact')
ck(catalog['records']['OSAP:2026.10:High52']['effective_project_version']=='HIGH52_REGISTERED_ADJUSTED_P_SUBEXPRESSION_FIXEDCASE_v1','High52_formal_catalog_version')
catalog['records'].clear();ck(len(api.catalog()['records'])==527,'catalog_return_copy_isolation')
T='ARTIFICIAL_SYNTHETIC';SIGNAL='2021-01-04T21:00:00+00:00'
def close(day):return datetime.combine(day,datetime.min.time(),timezone.utc)+timedelta(hours=21)
days=[];day=date(2018,1,2)
while day<=date(2020,12,31):
    if day.weekday()<5:days.append(day)
    day+=timedelta(days=1)
records=[]
for j,pid in enumerate([107345,108317,108939]):
    for i,day in enumerate(days):
        value=float(100+i*.07+j*3)
        ready=days[i+1]if i+1<len(days)else date(2021,1,4)
        row=dict(origin='REAL',security_id='SHARADAR:'+str(pid),native_security_id=pid,
                 session_date=datetime.combine(day,datetime.min.time()),source_snapshot_id='ARTIFICIAL_GENERATED_VALUES_ONLY',
                 source_file_id='ARTIFICIAL',source_observation_present=True,native_key_state='EXACT_SNAPSHOT_JOIN',
                 field_issue_mask=0,published_at=None,available_at=None,assumed_available_at=close(ready),
                 calendar_assumed_available_at=close(ready),parquet_physical_ordinal=j*10000+i,
                 open=value+.1,high=value+1,low=value-1,close=value,closeadj=value,closeunadj=value,volume=float(1000+3*i))
        row.update({f+'_purpose_quality_ready':True for f in ['open','high','low','close','closeadj','closeunadj','volume']})
        records.append(row)
month_payload=dict(data_origin=T,rows=records)
def month_build(payload):
    m=api._modules['support'].module('_B44_ACTUAL_MONTH',N/'C_REAL月窗与市场56共享接入_v45/bridge.py')
    runtime=m.Engine().prepare(deepcopy(payload['rows']),[],test_only=True)
    return dict(module=m,runtime=runtime,_d46_prepared_payload=payload)
month_ids=['SHARADAR:'+str(p)for p in [107345,108317,108939]]
def run(batch,ids,payload,builder,sources):
    header=api.header(batch,ids,origin=T,input_hash=api.digest(payload),reference_manifest='ARTIFICIAL_DECLARED_'+batch)
    scope=api.scope({batch:header},origin=T)
    factory=api.in_memory_factory({batch:header},{batch:builder},{batch:payload})
    requests=[api.request(s,scope)for s in sources]
    rows,receipt=api.calculate_real(requests,factory,scope)
    ck(all(sys.modules[k]is v for k,v in sentinels.items())and sys.path==oldpaths,'call_alias_restore_'+batch)
    ck(factory.prepare_counts=={batch:1},'one_shared_prepare_'+batch)
    ck(not receipt['actual_REAL_execution']and receipt['component_calls']==len(sources),'actual_artificial_components_'+batch)
    ck(len(rows)==len(ids)*len(sources),'full_keys_'+batch)
    return rows,receipt,scope,requests
month_rows,month_receipt,month_scope,month_requests=run('MONTH56',month_ids,month_payload,month_build,
    ['OSAP:2026.10:High52','OSAP:2026.10:Mom12m','OSAP:2026.10:Price'])
for row in month_rows:
    ck(row['state']=='FINITE','actual_month_finite_'+row['source_id']+row['security_id'])
    ck(row['unit_basis']==api.month.sources[row['source_id']]['output_unit'],'actual_month_correct_unit')
    if row['source_id'].endswith(':High52'):
        ck(row['raw_value']==1.0 and row['native_component_project_version']=='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P','actual_High52_native_formal_and_value')

sid='ARTIFICIAL:B44_FINANCE';fields=['assets','cashneq','cor','payables'];raw=[];selected=[]
periods=[('ARY','2017-12-31','2017-FY'),('ARY','2018-12-31','2018-FY'),('ARY','2019-12-31','2019-FY'),
         ('ARQ','2019-06-30','2019-Q2'),('ARQ','2019-09-30','2019-Q3'),('ARQ','2019-12-31','2019-Q4'),
         ('ARQ','2020-03-31','2020-Q1'),('ARQ','2020-06-30','2020-Q2')]
for i,(dim,rp,tag)in enumerate(periods):
    raw.append(dict(dimension=dim,reportperiod=rp,fiscalperiod=tag));filing=date.fromisoformat(rp)+timedelta(days=50)
    for field in fields:
        value={'assets':'100','cashneq':'10','payables':'20','cor':'400'if dim=='ARY'else'100'}[field]
        selected.append(dict(dimension=dim,reportperiod=rp,field=field,filing_date=str(filing),
                             assumed_available_at=close(filing+timedelta(days=1)).isoformat(),value=value,
                             status='valid_native_fact',source_quality_state='VALID',parquet_physical_ordinal=i,
                             source_row_group=0,source_row_offset=i,prepared_locator={'part_id':'ARTIFICIAL_B44'}))
sessions=[];day=date(2013,1,1)
while day<=date(2024,12,31):sessions.append((day,close(day).isoformat()));day+=timedelta(days=1)
meta=dict(origin='ARTIFICIAL',field_contracts={f:dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED')for f in fields},accounting={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'},identities={sid:dict(currency='USD',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')})
finance_payload=dict(data_origin=T,raw=raw,selected=selected,fields=fields,sessions=sessions,meta=meta)
def finance_build(payload):
    m=api._modules['support'].module('_B44_ACTUAL_FINANCE',N/'B_REAL财报162共享接入_v36/bridge.py')
    ctx=m.SelectedFiscalContext(sid,deepcopy(payload['raw']),deepcopy(payload['selected']),payload['fields'],payload['sessions'],'ARTIFICIAL')
    return dict(module=m,contexts={sid:ctx},meta=payload['meta'],_d46_prepared_payload=payload)
finance_rows,finance_receipt,_,_=run('FISCAL162',[sid],finance_payload,finance_build,['JKP153:cash_at','JKP-EXT251:ap_days'])
for row in finance_rows:
    ck(row['state']=='FINITE'and type(row['raw_value'])is Fraction,'actual_fiscal_finite_Fraction')
    ck(row['unit_basis']==api.fiscal.sources[row['source_id']]['output_unit'],'actual_fiscal_correct_unit')
    ck(row['raw_value']==(Fraction(1,10)if row['source_id'].endswith(':cash_at')else Fraction(73,4)),'independent_simple_fiscal_literal')
boundary_receipts=[]
for state in ['SOURCE_NULL','HELD']:
    payload=deepcopy(finance_payload)
    for cell in payload['selected']:
        if cell['field']=='cashneq':
            cell.update(value=None,status='missing_source'if state=='SOURCE_NULL'else'rejected_quality',
                        source_quality_state='SOURCE_NULL'if state=='SOURCE_NULL'else'REJECTED')
    rows,receipt,_,_=run('FISCAL162',[sid],payload,finance_build,['JKP153:cash_at'])
    ck(rows[0]['state']==state and rows[0]['raw_value']is None and rows[0]['raw_kind']=='rational_exact','actual_fiscal_'+state+'_typed_NULL')
    ck(rows[0]['unit_basis']=='DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO','actual_fiscal_'+state+'_unit')
    boundary_receipts.append(receipt)
for state in ['SOURCE_NULL','HELD']:
    payload=deepcopy(month_payload)
    for row in payload['rows']:
        if row['session_date'].strftime('%Y-%m')=='2020-12':
            row['close_purpose_quality_ready']=False
            row['field_issue_mask']=8 if state=='SOURCE_NULL' else 776
            if state=='SOURCE_NULL':row['close']=None
    rows,receipt,_,_=run('MONTH56',month_ids,payload,month_build,['OSAP:2026.10:High52'])
    ck(all(r['state']==state and r['raw_value']is None and r['raw_kind']=='float64'for r in rows),'actual_month_'+state+'_typed_NULL')
    ck(all(r['unit_basis']=='DIMENSIONLESS_PRICE_RATIO'and r['native_component_project_version']=='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P'for r in rows),'actual_month_'+state+'_metadata')
    boundary_receipts.append(receipt)
class Never:
    def __getattr__(self,name):raise AssertionError('NO_FACTORY_FOR_REJECTED_REQUEST')
wrong=deepcopy(month_requests[0]);wrong['project_version']='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P'
rejected,receipt=api.calculate_real([wrong],Never(),month_scope)
ck(receipt['component_calls']==0 and all(r['state']=='REJECTED'and r['raw_value']is None for r in rejected),'old_High52_request_rejected_before_prepare')
ck(all(r['unit_basis']=='BOUND_SOURCE_COMPONENT_UNITS'and 'native_component_project_version'not in r for r in rejected),'internal_metadata_rejection_exact_original_path')
def forged_build(payload):
    objects=month_build(payload);original=objects['runtime'].calculate
    def calculate(source,native):
        row=original(source,native);row.update(project_version='WRONG_WORKER_VERSION',_d46_metadata_only_rejection=True);return row
    objects['runtime'].calculate=calculate
    return objects
forged_rows,_,_,_=run('MONTH56',month_ids,month_payload,forged_build,['OSAP:2026.10:High52'])
ck(all(r['state']=='REJECTED'and r['raw_value']is None and any('FORBIDDEN_WORKER_CONTROL_FIELD'in x for x in r['reason_codes'])for r in forged_rows),'worker_flag_cannot_bypass_native_checks')
ck(not attempts,'zero_REAL_body_or_old_answer_attempts')
sink=api._modules['support'].module('_B44_OUTPUT',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
support_reads=api._modules['support'].READS
sink.write_json('public_result_release.json',dict(status='PASS_ACTUAL_ENTRY_PUBLIC_COMPONENTS_NOT_REAL',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),positive_component_rows=len(month_rows)+len(finance_rows),month_receipt=month_receipt,finance_receipt=finance_receipt,NULL_HELD_receipts=boundary_receipts,REAL_body_attempts=attempts,REAL_body_reads=0,old_answer_reads=0,actual_component_source_calls=9,negative_forged_worker_call=1,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,component_public_read_bytes=sum(r['bytes']for r in support_reads),entry_pinned_read_bytes=api.bindings['total_public_bytes'],public_full_open_conservative_upper=sum(r['full_open_upper']for r in public_events),public_events=public_events,scope='Actual D46 calculate_real + actual Engine.calculate / B36.calculate / normalize; new ARTIFICIAL values only; 5representative routes plus NULL/HELD, not all527 integration'))
for k,old in oldmods.items():
    if old is None:sys.modules.pop(k,None)
    else:sys.modules[k]=old
print('PASS_B44_ACTUAL_ENTRY',len(checks),'PID',os.getpid())
