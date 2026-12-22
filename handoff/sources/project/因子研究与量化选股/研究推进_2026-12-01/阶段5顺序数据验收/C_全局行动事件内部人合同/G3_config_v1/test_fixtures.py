"""Artificial fixtures run through unchanged A kernel; no source body reads."""
from decimal import Decimal
from pathlib import Path
import importlib.util,json,sys
import pyarrow as pa
D=Path(__file__).resolve().parent;A=D.parent.parent/'全局公共清洗实现_v1'
spec=importlib.util.spec_from_file_location('G3_actual_A_kernel',A/'kernel.py');kernel=importlib.util.module_from_spec(spec);spec.loader.exec_module(kernel)
specs=json.loads((D/'table_specs.json').read_text());fields={(t,f['name']):f for t,s in specs.items() for f in s['fields']};checks=[];cases=[]
def check(t,n,raw,expected,codes):
 f=fields[t,n];out,status,qc=kernel.convert(pa.array(raw,pa.string()),f)
 assert out.to_pylist()==expected,(t,n,out.to_pylist(),expected)
 assert status.to_pylist()==codes,(t,n,status.to_pylist(),codes)
 assert qc['rows']==len(raw)
 cases.append({'table':t,'field':n,'raw':raw,'typed':[None if x is None else str(x) for x in out.to_pylist()],'status':status.to_pylist(),'qc':qc,'output_type':str(out.type)})
 return qc
# Exercise all33 configs, respecting physical order, without reading any source values.
for (t,n),f in fields.items():
 raw={'date':'2024-02-29','decimal':'0','bool':'Y','text':'NA'}[f['kind']]
 out,st,qc=kernel.convert(pa.array([raw,'',None],pa.string()),f)
 expected_first=0 if f['kind']!='text' or f['allowed_codes'] is None or raw in f['allowed_codes'] else 10
 assert st.to_pylist()==[expected_first,2,1]
 assert len(out)==3 and out[1].as_py() is None and out[2].as_py() is None
 checks.append(t+'.'+n+' configured conversion/empty/null')
check('insiders','securityadcode',['NA','ND','D','X','',None],['NA','ND','D','X',None,None],[0,0,0,10,2,1])
check('actions','ticker',['NA','N/A',' A ',None,''],['NA','N/A',' A ',None,None],[0,0,0,1,2])
check('actions','action',['dividend','acquisitionof','mergerfrom','spinoff','NOT_A_KNOWN_ACTION'],['dividend','acquisitionof','mergerfrom','spinoff','NOT_A_KNOWN_ACTION'],[0,0,0,0,10])
q=check('actions','value',['0','-2.5','1.234567890123456789','1e-18','1e-19','1e80','NaN','Infinity','NA','N/A',' 1 ',None,''],[Decimal(0),Decimal('-2.5'),Decimal('1.234567890123456789'),Decimal('1e-18'),None,None,None,None,None,None,None,None,None],[0,0,0,0,6,11,5,5,4,4,4,1,2])
assert q['observed_numeric_zero']==1 and q['observed_numeric_negative']==1
for n in ['date','transactiondate','dateexercisable','expirationdate']:
 check('insiders',n,['2024-02-29','2023-02-29','2024-02-30','0000-01-01','20240229','２０２４-02-29','2024-2-29','Immediately','N/A','',None],[__import__('datetime').date(2024,2,29)]+[None]*10,[0,7,7,7,7,7,7,7,7,2,1])
check('insiders','isdirector',['Y','N','y','1','NA','N/A','',None],[True,False,None,None,None,None,None,None],[0,0,8,8,8,8,2,1])
check('events','eventcodes',['11','37','11;22','99','',None],['11','37','11;22','99',None,None],[0,0,10,10,2,1])
check('insiders','securitytitle',['Com;ClA','Opt;UNLISTED','',None],['Com;ClA','Opt;UNLISTED',None,None],[0,0,2,1])
check('insiders','officertitle',['CEO;Pres','UnknownRole','',None],['CEO;Pres','UnknownRole',None,None],[0,0,2,1])
check('insiders','formtype',['3','RESTATED4','RESTATED 4','',None],['3','RESTATED4','RESTATED 4',None,None],[0,0,0,2,1])
q=check('insiders','rownum',['0','123','1e2','1.0','-1','1.5','9007199254740993','',None],[Decimal(0),Decimal(123),Decimal(100),Decimal(1),Decimal(-1),None,Decimal('9007199254740993'),None,None],[0,0,0,0,0,6,0,2,1])
assert q['observed_numeric_negative']==1
check('insiders','transactionvalue',['1.2','0','-0.1','1e6'],[Decimal('1.2'),Decimal(0),Decimal('-0.1'),Decimal('1e6')],[0,0,0,0])
f=fields['insiders','transactionvalue'];assert f['scale_power10']==0 and f['conversion_confirmed'] is False and f['unit_interpretation_status']=='UNIT_CONFLICT_NOT_CANONICAL_USD'
f=fields['actions','value'];roles={r['indicator']:r for r in f['action_unit_selector']['codebook']}
assert len(roles)==71 and roles['acquisitionof']['unittype']=='USD millions' and roles['dividend']['unittype']!=roles['acquisitionof']['unittype']
assert fields['insiders','securityadcode']['not_applicable'] is False
assert fields['events','eventcodes']['kind']=='text' and fields['insiders','securitytitle']['kind']=='text'
# Actual public ID lexical contract tested as a reusable kind, not invented physical native column.
out,status,qc=kernel.convert(pa.array(['1','123','1٢','0','-1','1.0','9223372036854775808','',None]),{'kind':'native_id'})
assert out.to_pylist()==[1,123,None,None,None,None,None,None,None] and status.to_pylist()==[0,0,9,9,9,9,11,2,1]
# clean_batch origin locator and unsupported identity remain explicit on artificial complete rows.
for t,s in specs.items():
 raw={f['name']:pa.array([{'date':'2024-02-29','decimal':'0','bool':'Y','text':'NA'}[f['kind']]],pa.string()) for f in s['fields']}
 facts,issues,qc=kernel.clean_batch(pa.table(raw),s['fields'],3,100,table=t)
 assert len(facts)==1 and facts['parquet_physical_ordinal'][0].as_py()==100 and facts['source_row_group'][0].as_py()==3 and facts['source_row_offset'][0].as_py()==0
 assert facts['native_security_id'].null_count==1 and facts['candidate_native_security_id'].null_count==1 and facts['native_key_state'][0].as_py()=='OUT_OF_SCOPE'
 assert not s['authorized'] and s['published_at'] is None and s['available_at'] is None and s['assumed_available_at'] is None and s['availability_model_id'] is None
 assert 'issuername' not in [f['name'] for f in s['fields']]
 assert all(f['scale_power10']==0 for f in s['fields'])
checks+=['exact numeric precision/overflow/no silent rounding','zero/negative retained with QC','NA acquisition valid;N/A not blanket null','strict dates and ASCII IDs through shared kernel','unknown event text preserved+flagged;no split inference','semicolon codes preserved as text,not mis-split on space','transactionvalue unit conflict remains unresolved despite lexical VALID','action units remain exact-code-role-dependent','rownum fractional rejected;negative semantic gate explicitly not implemented','actual/assumed clocks NULL;configuration not production authorization','clean_batch actual locator + no false native identity']
result={'status':'PASS_ARTIFICIAL_FIXTURES_CONFIG_ONLY','physical_fields_tested':len(fields),'all33_convert_calls_exercised':True,'specialized_cases':cases,'checks':checks,'raw_source_body_reads':0,'raw_source_RG_reads':0,'production_tables_built':0,'kernel_modified':False,'native_identity_materialized':False,'unit_conversions_proved':'identity scale0 only;no canonical monetary conversion','important_kernel_gaps':['rownum negative parsed as exactDecimal and reported by QC,not row-domain-invalid status','semicolon-code unknown semantic validation not performed','action role unit routing/transactionvalue conflict not automatically kernel code12 atscale0','three tables clean_batch native state OUT_OF_SCOPE;not exact identity','no availability models materialized'],'environment':{'python':sys.version,'pyarrow':pa.__version__}}
(D/'fixture_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':result['status'],'fields':len(fields),'specialized_cases':len(cases),'raw_body_reads':0},ensure_ascii=False))
