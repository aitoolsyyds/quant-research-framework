"""Artificial contract documents only. No numeric kernel/real dataset is executed."""
from pathlib import Path
from datetime import date
import json,copy,hashlib
import pyarrow.parquet as pq
import pyarrow.dataset as ds
import real_entry as e
D=Path(__file__).resolve().parent;p=json.loads((D/'policy.json').read_text());p.pop('calendar_reference',None);checks=[];attempts=[]
def forbidden(*a,**kw):attempts.append(str(a[:1]));raise AssertionError('NO_DATA_BODY_ACCESS_IN_CONTRACT_TASK')
pq.ParquetFile=forbidden;pq.read_table=forbidden;ds.dataset=forbidden
scope=e._scope(p);cols=['security_id','permaticker','date','close','field_issue_mask','source_row_id','bar_close_at','assumed_available_at','snapshot_id']
m={'schema_version':'rsi-real-input.1','origin':'REAL','scope':scope,'qualification_month':'202012','selection_proof':{'security_ids':p['security_ids'],'rule':p['selection_rule']},'expected_sessions_per_security':3,'snapshot_id':'ARTIFICIAL_CONTRACT_METADATA_NOT_ACTUAL_DATA','rows_by_security':{s:1 for s in p['security_ids']},'datasets':[{'path':str(Path(p['input_root'])/'FIXTURE_METADATA_NOT_A_REAL_FILE.parquet'),'bytes':123,'sha256':'0'*64,'rows':3,'columns':cols}],'calendar':{'path':str(Path(p['input_root'])/'FIXTURE_METADATA_NOT_A_REAL_FILE.csv'),'bytes':100,'sha256':'0'*64,'rows':3}}
assert e._validate_scope(p,m)==m;checks.append('positive synthetic REAL-schema metadata only;no datafiles exist/opened')
def rejected(name,fn):
 try:fn()
 except (ValueError,FileNotFoundError,AssertionError) as x:checks.append({'rejected':name,'reason':str(x)});return
 raise AssertionError(name+' accepted')
def change(path,value):
 obj=copy.deepcopy(m);x=obj
 for k in path[:-1]:x=x[k]
 x[path[-1]]=value;return obj
for name,path,value in [('originartificial',['origin'],'ARTIFICIAL'),('wrongnative',['scope','security_ids'],['SHARADAR:1']*3),('floatperiod',['scope','parameters','timeperiod'],14.0),('unit',['scope','unit'],'USD/nominalshare'),('scoremonth',['scope','score_period'],'202101'),('seed',['scope','seed_start'],'2018-01-03'),('signal',['scope','signal_available_at'],'2020-12-31T21:00:00Z'),('substitutionproof',['selection_proof','security_ids'],p['security_ids'][1:]),('800limit',['rows_by_security',p['security_ids'][0]],801),('calbool',['expected_sessions_per_security'],True)]:rejected(name,lambda path=path,value=value:e._validate_scope(p,change(path,value)))
for column in ['label','forward_return','future_wealth','innocent_future_alias']:
 obj=copy.deepcopy(m);obj['datasets'][0]['columns'].append(column);rejected('positive columnwhitelist:'+column,lambda obj=obj:e._validate_scope(p,obj))
obj=copy.deepcopy(m);obj['datasets'][0]['path']=str(D/'wrong_root.parquet');rejected('input root wrong',lambda:e._validate_scope(p,obj))
obj=copy.deepcopy(m);obj['datasets'][0]['bytes']=16*1024**2+1;rejected('dataset bytes bound',lambda:e._validate_scope(p,obj))
# Pure receipt documents are artificial fixtures,not real rootapproval files.
ref={'path':str(D/'FIXTURE.json'),'bytes':1,'sha256':'0'*64};refs={k:dict(ref)for k in ['input_receipt','input_manifest','entry_receipt','run_authorization']};codehash=e.digest(D/'real_entry.py');policyhash=e.digest(D/'policy.json')
ir={'schema_version':'rsi-real-input-acceptance.1','status':'CONTROLLER_ACCEPTED_RSI_REAL_INPUT','stage':6,'input_manifest':refs['input_manifest'],'scope':scope};er={'status':'CONTROLLER_ACCEPTED_RSI_REAL_ENTRY','stage':6,'component_code_sha256':codehash,'policy_sha256':policyhash};ra={'status':'CONTROLLER_AUTHORIZED_RSI_REAL_NUMERIC_RUN','stage':6,'origin':'REAL','input_receipt':refs['input_receipt'],'input_manifest':refs['input_manifest'],'entry_receipt':refs['entry_receipt'],'component_code_sha256':codehash,'policy_sha256':policyhash,'scope':scope}
assert e._validate_approvals(p,ir,er,ra,refs,codehash,policyhash);checks.append('threeapprovalschemas positive contractfixturesonly;nottrustedfiles')
for kind,key,value in [('input','status','WRONG'),('input','stage',7),('entry','component_code_sha256','bad'),('run','policy_sha256','bad'),('run','origin','ARTIFICIAL'),('run','input_manifest',dict(ref,sha256='1'*64))]:
 x,y,z=copy.deepcopy(ir),copy.deepcopy(er),copy.deepcopy(ra);target={'input':x,'entry':y,'run':z}[kind];target[key]=value
 rejected('receipt-'+kind+'-'+key,lambda x=x,y=y,z=z:e._validate_approvals(p,x,y,z,refs,codehash,policyhash))
rejected('public prepare missing rootinputreceipt',lambda:e.prepare_real())
rejected('public calculate missing rootinputreceipt before kernel/data',lambda:e.calculate_real())
fixture=D/'fixture_receipt.json';fixture.write_text(json.dumps(ir));binding={'path':str(fixture),'bytes':fixture.stat().st_size,'sha256':e.digest(fixture)}
rejected('untrustedreceiptroot',lambda:e.prepare_real(input_receipt=binding))
rejected('metadatahashwrong',lambda:e.metadata(dict(binding,sha256='0'*64),D))
assert e.metadata(binding,D)==ir;checks.append('generic metadata hash positive onownfixture;not publictrustedroot')
v1=e._v1(p)
cal=[{'session_date':'2018-01-02','close_at':'2018-01-02T21:00:00Z','assumed_available_at':'2020-12-30T21:00:00Z'},{'session_date':'2020-12-30','close_at':'2020-12-30T21:00:00Z','assumed_available_at':'2020-12-31T21:00:00Z'},{'session_date':'2020-12-31','close_at':'2020-12-31T21:00:00Z','assumed_available_at':'2021-01-04T21:00:00Z'}]
# Artificial 3-date toy tests calendar rules,not asserted actual US session coverage.
dates,close,avail,signal=e._validate_calendar(cal,p,m,v1);checks.append('toy calendar clock chain endpoint matchesmetadata;notmarketcalendarproof')
for kind in ['bad_date','backwards_clock','wrongendpointclock','missingdate']:
 bad=copy.deepcopy(cal)
 if kind=='bad_date':bad[0]['session_date']='2018-01-03'
 if kind=='backwards_clock':bad[0]['assumed_available_at']='2017-01-01T21:00:00Z'
 if kind=='wrongendpointclock':bad[-1]['assumed_available_at']='2021-01-05T21:00:00Z'
 if kind=='missingdate':bad=bad[:-1]
 rejected('calendar-'+kind,lambda bad=bad:e._validate_calendar(bad,p,m,v1))
row={'security_id':p['security_ids'][0],'permaticker':107345,'date':'2018-01-02','field_issue_mask':0,'source_row_id':0,'snapshot_id':m['snapshot_id']};assert e._validate_row(row,p,m,close)[0]==p['security_ids'][0];checks.append('rowidentitymetadata +zeroordinal accepted without math')
for key,value in [('permaticker',108317),('date','2021-01-05'),('snapshot_id','other'),('source_row_id',-1),('origin','ARTIFICIAL')]:rejected('row-'+key,lambda key=key,value=value:e._validate_row(dict(row,**{key:value}),p,m,close))
assert not attempts
(D/'contract_fixture_result.json').write_text(json.dumps({'status':'PASS_CONTRACT_METADATA_FIXTURES_ONLY','checks':checks,'count':len(checks),'data_read_attempts':attempts,'actual_REALdataset_read':False,'calculate_real_called_only_missingapproval_rejection':True,'RSI_kernel_calls':0,'real_security_values':0,'no_ArtificialInput_instantiated':True,'limits':['B actualformalcontract notyetadopted','no signedrootinput/entry/run filesyet','no realbodyor numericexecutionaccepted']},ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':'PASS_CONTRACT_METADATA_FIXTURES_ONLY','checks':len(checks),'data_attempts':len(attempts),'RSI_kernel_calls':0}))
