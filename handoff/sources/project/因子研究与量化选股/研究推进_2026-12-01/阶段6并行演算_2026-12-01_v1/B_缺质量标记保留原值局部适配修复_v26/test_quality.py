from pathlib import Path
from copy import deepcopy
from dataclasses import asdict
import api,json,sys,os,hashlib,time,resource,traceback
H=Path(__file__).resolve().parent;N=H.parent;OUT=H/'artificial_run1';OUT.mkdir(exist_ok=False);checks=[];start=time.monotonic();events=[]
def check(n,x):
 assert x,n;checks.append(n)
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(os.fsdecode(a[0])).resolve();w=isinstance(a[1],str)and any(z in a[1]for z in'wa+')or isinstance(a[2],int)and a[2]&3
 if p.is_relative_to(N)and p.suffix in['.parquet','.csv','.zip','.npz','.npy','.arrow','.duckdb']:raise RuntimeError('PRIVATE_BODY_FORBIDDEN')
 if w and p.is_relative_to(N)and not p.is_relative_to(OUT):raise RuntimeError('ONLY_OWN_RUN_WRITES')
 if p.is_relative_to(N):events.append(dict(path=str(p),writing=bool(w)))
sys.addaudithook(audit)
try:
 b24=api.base();m=b24.patched21();R=m.Registry()
 with b24.isolated():
  core=m.module('_B26_public_fiscal',R.data['groups']['FISCAL155']['entry']);sys.modules['fiscal_context']=core;fx=b24.load('_B26_public_fixture',ref(N/'D_财报155上下文缺失与合并修复_v31/test_fiscal.py'));facts,fmeta=fx.fixture()
 fields=sorted({f for r in R.data['records'].values()for f in r['context_fields']})
 for row in facts:
  for j,f in enumerate(fields):
   if f not in row['values']:row['values'][f]=str(500+19*j+int(row['reportperiod'][:4])%2000);row['quality'][f]='VALID'
 for ident in fmeta['identities'].values():ident['entity_scope']='ISSUER'
 fmeta['field_units']={f:dict(m.UNIT)for f in fields};fmeta['accounting_basis']=dict(m.ACCOUNTING);fmeta['report_range']=['2009-01-01','2020-12-31'];meta=dict(version=m.VERSION,origin='ARTIFICIAL',fiscal=fmeta);payload=dict(monthly_rows=[],high52_rows=[],fiscal_facts=facts);security=next(iter(fmeta['identities']))
 def req(sid):
  r=R.data['records'][sid];return R.call(sid,request_id=sid,security_id=security,period_id='202012',signal_at='2021-01-04T21:00:00Z',**{k:r[k]for k in ['source_version','project_version','input_basis','parameters','roles']})
 cases=[('cashneq','JKP153:cash_at','OSAP:2026.10:GPlag'),('ebitda','JKP153:op_at','JKP153:opex_at'),('rnd','JKP153:op_at','JKP153:opex_at')];evidence=[]
 for field,affected,unaffected in cases:
  calls=[req(affected),req(unaffected)];base,_=api.calculate_210_supplied(calls,context_meta=meta,load_payload=lambda:payload);pp=deepcopy(payload)
  for row in pp['fiscal_facts']:row['quality'].pop(field,None)
  snapshot=m.canonical(pp);sourcehash=hashlib.sha256(m.canonical(dict(metadata=meta,payload=pp)).encode()).hexdigest();old_b24=b24.load('_B26_unpatched_B24',json.loads((H/'bindings.json').read_text())['base_api']);old,_=old_b24.calculate_210_supplied(calls,context_meta=meta,load_payload=lambda:pp);check('reproduce_quality_only_old_entity_poison:'+field,[r.value_status for r in old]==['REJECTED','REJECTED'])
  loads=[];fixed,receipt=api.calculate_210_supplied(calls,context_meta=meta,load_payload=lambda:(loads.append(1)or pp));check('one_loader:'+field,loads==[1]);check('payload_untouched:'+field,m.canonical(pp)==snapshot);check('dependent_HELD_not_zero_or_sourceNULL:'+field,fixed[0].value_status=='HELD'and fixed[0].raw_value is None);check('unaffected_value_state_clock_exact:'+field,all(getattr(fixed[1],k)==getattr(base[1],k)for k in['raw_value','value_status','latest_input_available_at','signal_available_at','value_kind','unit_basis']));check('original_hash_exact:'+field,receipt['original_artificial_logical_input_sha256']==sourcehash)
  changes=[x for x in receipt['physical_absence_normalization']if x['field']==field];check('original_present_quarantine_sidecar:'+field,bool(changes)and all(x['original_value_present']and x['missing_quality']and not x['missing_value']and x['prepared_value_quarantined']and x['quality']=='CACHE_GAP'for x in changes))
  evidence.append(dict(field=field,old=[asdict(x)for x in old],fixed=[asdict(x)for x in fixed],baseline=[asdict(x)for x in base],original_input_sha256=sourcehash,normalization=changes))
 # Legitimate RD source missing->0 differs from unknown quality; caller supplies explicit source state.
 calls=[req('JKP153:op_at'),req('JKP153:opex_at')];source=deepcopy(payload);zero=deepcopy(payload)
 for r in source['fiscal_facts']:r['values']['rnd']=None;r['quality']['rnd']='SOURCE_MISSING'
 for r in zero['fiscal_facts']:r['values']['rnd']='0';r['quality']['rnd']='VALID'
 ss,sreceipt=api.calculate_210_supplied(calls,context_meta=meta,load_payload=lambda:source);zz,_=api.calculate_210_supplied(calls,context_meta=meta,load_payload=lambda:zero);check('legitimate_RD_SOURCE_MISSING_zero_branch_preserved',ss[0].value_status=='FINITE'and ss[0].raw_value==zz[0].raw_value);check('legitimate_RD_no_quarantine',not sreceipt['physical_absence_normalization'])
 # Same missing quality case remains unknown even if original unqualified value happens to be 0.
 unknown_zero=deepcopy(zero)
 for r in unknown_zero['fiscal_facts']:r['quality'].pop('rnd')
 rz,_=api.calculate_210_supplied(calls,context_meta=meta,load_payload=lambda:unknown_zero);check('unqualified_zero_not_legal_RD_zero',rz[0].value_status=='HELD'and rz[0].raw_value is None and rz[1].value_status=='FINITE')
 # Existing B24 physical both-key case stays local, with no source-value restoration.
 both=deepcopy(payload)
 for row in both['fiscal_facts']:row['values'].pop('cashneq');row['quality'].pop('cashneq')
 rr,_=api.calculate_210_supplied([req('JKP153:cash_at'),req('OSAP:2026.10:GPlag')],context_meta=meta,load_payload=lambda:both);check('both_key_absence_regression',rr[0].value_status=='HELD'and rr[1].value_status=='FINITE')
 result=dict(status='EXECUTOR_PASS_QUALITY_ONLY_LOCAL_QUARANTINE_PENDING_INDEPENDENT_QA',PID=os.getpid(),exit_code=0,checks=checks,count=len(checks),cases=3,REAL_or_old_value_reads=0,old173_1386_840_replays=0,new_math_count=0,effects=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 (OUT/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(OUT/'targeted_evidence.json').write_text(json.dumps(evidence,ensure_ascii=False,default=str,indent=2)+'\n');(OUT/'open_audit.json').write_text(json.dumps(events,ensure_ascii=False,separators=(',',':'))+'\n');print('PASS_B26',len(checks),result['PID'],result['RSS_bytes'])
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'checks_completed.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise
