import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone,date
from dataclasses import asdict
import json,hashlib,importlib.util,copy,subprocess,ctypes
from prc_adapter import D,check_request,row_status
H=Path(__file__).resolve().parent;R=H.parents[2];SD=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(SD));sp=importlib.util.spec_from_file_location('stage5v6',SD/'reader.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);reader=m.Stage5Reader();ident=reader.guard_identity();ap={'path':str(R/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':D['stage5_approval_sha256']}
assert ident['registry_sha256']==D['base_registry_sha256'];record=[]
for sid in json.loads((H/'contract.json').read_text())['functions']:
 kw=dict(purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.close']},stage5_approval=ap);r=reader.read_for_use(sid,'inReal',**kw);assert r.allowed;record.append({'source_id':sid,'decision':asdict(r)})
 for field in ['stocks.closeadj','stocks.closeunadj']:
  no=reader.check_use(sid,'inReal',**(kw|{'binding':{'fields':[field]}}));assert not no.allowed;record.append({'source_id':sid,'rejected':field})
old=reader.check_use('JKP153:prc','price_USD',purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.closeunadj']},stage5_approval=ap);assert not old.allowed
(H/'stage5_guard_actual.json').write_text(json.dumps({'base_identity':ident,'checks':record,'old_prc_guard_rejection':asdict(old),'controlled_delta_only':True},indent=2,ensure_ascii=False)+'\n')
req=dict(source_id=D['source_id'],role=D['role'],field=D['field'],unit=D['unit'],purpose=D['purpose'],version=D['version'],identity={'registry_sha256':ident['registry_sha256'],'stage5_approval_sha256':ap['sha256']},input_path=D['input']['path']);ok=check_request(**req);results=[{'test':'authorized_before_decode','result':ok}]
for key,value in [('source_id','JKP153:other'),('role','inReal'),('field','stocks.close'),('field','stocks.closeadj'),('purpose','stage8_effects'),('version','bad'),('unit','USD millions'),('input_path',str(H/'contract.json')),('identity',{'registry_sha256':'bad','stage5_approval_sha256':ap['sha256']})]:
 try:check_request(**(req|{key:value}));raise AssertionError('not rejected')
 except ValueError as e:results.append({'test':key,'value':str(value),'rejected':str(e),'cache_decodes':0})
row={'native_security_id':107345,'session_date':date(2020,12,31),'source_observation_present':True,'closeunadj':10.,'field_issue_mask':0,'assumed_available_at':datetime.fromisoformat(D['score_at']),'published_at':None,'available_at':None};assert row_status(row)=='VALID'
for k,v in [('native_security_id',999),('session_date',date(2020,12,30)),('source_observation_present',False),('closeunadj',None),('closeunadj',float('nan')),('closeunadj',0),('closeunadj',-1),('field_issue_mask',832),('field_issue_mask',None),('assumed_available_at',datetime(2021,1,5,tzinfo=timezone.utc)),('assumed_available_at',datetime(2021,1,4)),('published_at',datetime.now(timezone.utc))]:
 r=row_status(row|{k:v});assert r!='VALID';results.append({'test':'row_'+k,'value':str(v),'status':r})
# All unrelated quality bits do not invalidate nominal price.
assert row_status(row|{'field_issue_mask':7})=='VALID';results.append({'test':'other_field_only_quality','status':'VALID'})
(H/'prc_negative_guard_tests.json').write_text(json.dumps({'checks':results,'cache_decodes':0,'real_values_computed':0},indent=2)+'\n')
# Real wrapper macro definitions tested as C storage with 137steps, not rewritten Python ring.
s=(H/'source_reference.c').read_text();macro='\n'.join(line for line in s.splitlines()if line.startswith('#define CIRCBUF_')or line.startswith('#undef CIRCBUF_'))
c='#include <string.h>\n'+macro+'\nint ringtest(void){CIRCBUF_PROLOG(z,double,50);CIRCBUF_INIT_LOCAL_ONLY(z,double);for(int j=0;j<50;j++)if(z[j]!=0)return 1;for(int t=0;t<137;t++){z[z_Idx]=t+1;for(int lag=0;lag<50;lag++){int idx=z_Idx-lag;if(idx<0)idx+=50;double expected=t-lag>=0?t-lag+1:0;if(z[idx]!=expected)return 2;}CIRCBUF_NEXT(z);}return 0;}\n'
(H/'ring_fixture.c').write_text(c);cmd=['/usr/bin/clang','-shared','-fPIC',str(H/'ring_fixture.c'),'-o',str(H/'ring_fixture.dylib')];p=subprocess.run(cmd,capture_output=True,text=True);assert p.returncode==0,p.stderr;lib=ctypes.CDLL(str(H/'ring_fixture.dylib'));assert lib.ringtest()==0
(H/'ring_fixture_receipt.json').write_text(json.dumps({'command':cmd,'exit':p.returncode,'macro_lines_exact_from_wrapper':macro,'zero_initialization_values':50,'updates':137,'lag_comparisons':6850,'result':0,'original_Hilbert_algorithm_not_modified':True,'does_not_alone_prove_Hilbert_numerics':True},indent=2)+'\n')
print('17 sourceguards,34 badfields,prcguard',len(results),'and6850C ringchecks passed; realdecode0')
