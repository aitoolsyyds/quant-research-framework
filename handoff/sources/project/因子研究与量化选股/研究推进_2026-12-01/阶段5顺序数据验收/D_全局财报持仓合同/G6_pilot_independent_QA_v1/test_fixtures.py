"""Artificial tokens and JSON-layout fixtures only. No data-body imports or reads."""
import hashlib,json,sys,tempfile,subprocess
from datetime import date,datetime,timezone
from decimal import Decimal,getcontext
from pathlib import Path
from unittest.mock import patch
import oracle
P=Path(__file__).resolve().parent
CONFIG=P.parent/'G6_config_v1/field_specs_64.json'
checks=[]

def ck(name,ok,detail=None):
    checks.append({'name':name,'pass':bool(ok),'detail':detail})
    if not ok: raise AssertionError(name)

def rejected(name,call,kind):
    try: call()
    except kind as e: ck(name,True,str(e))
    else: ck(name,False,'unexpected acceptance')

fields=json.loads(CONFIG.read_text())
ck('64accepted_fields',len(fields)==64)
ck('module_has_no_thirdparty_or_A_imports',not any(n in sys.modules for n in ['kernel','schema_config','bounded_kernel','bounded_store','pyarrow']))
old_prec=getcontext().prec
getcontext().prec=6
powers={6:['1250000','0','-2000000','100000000'],3:['1250','0','-2000','100000'],0:['1.25','0','-2','100'],-2:['0.0125','0','-0.02','1']}
raw=['1.25','0','-2','1e2',None,'','NA','NaN']
for f in fields:
    name=f['table']+'.'+f['name']
    if f['kind']=='decimal':
        expected=[Decimal(x)for x in powers[f['scale_power10']]]+[None]*4
        for i,(token,value,code) in enumerate(zip(raw,expected,[0,0,0,0,1,2,4,5])):
            got=oracle.evaluate(token,f)
            ck(name+'_parse_'+str(i),got.value==value and got.parse_code==code)
    elif f['kind']=='date':
        for token,value,code in [('2020-02-29',date(2020,2,29),0),('2021-02-29',None,7),('2020-6-30',None,7),('2020-06-30',date(2020,6,30),0),('NA',None,7),('',None,2),(None,None,1)]:
            got=oracle.evaluate(token,f);ck(name+'_'+str(token),got.value==value and got.parse_code==code)
    elif f['name']=='securitytype':
        for token,code in [('SHR',0),('PUT',0),('FND',0),('DBT',0),('ZZZ',10),('NA',10),('shr',10)]:
            got=oracle.evaluate(token,f);ck(name+'_'+token,got.value==token and got.parse_code==code)
    else:
        for token,value,code in [('NA','NA',0),('000001','000001',0),(' A ',' A ',0),('',None,2),(None,None,1)]:
            got=oracle.evaluate(token,f);ck(name+'_'+str(token),got.value==value and got.parse_code==code)
counts=[f for f in fields if f['semantic_count_int64_target']]
ck('16countfields_have_declarative_adapter',len(counts)==16)
for f in counts:
    for token,mask,codes in [('0',0,()),('-1',10,(1001,1003)),('1.5',1,(1000,)),('9223372036854775807',0,()),('9223372036854775808',8,(1003,)),('-0',0,()),(None,0,())]:
        got=oracle.evaluate(token,f)
        ck(f['table']+'.'+f['name']+'_count_'+str(token),got.domain_mask==mask and got.domain_codes==codes,{'mask':got.domain_mask,'codes':got.domain_codes})
    ck(f['table']+'.'+f['name']+'_value_not_rewritten',oracle.evaluate('-1',f).value==Decimal('-1') and oracle.evaluate('1.5',f).value==Decimal('1.5'))
base={'kind':'decimal','decimal_precision':76,'decimal_scale':18,'scale_power10':0,'conversion_confirmed':True}
for token,value,code in [
 ('1234567890123456789012345678901234567890123456789012345678.123456789012345678',Decimal('1234567890123456789012345678901234567890123456789012345678.123456789012345678'),0),
 ('1e58',None,11),('1e-18',Decimal('1e-18'),0),('1e-19',None,6),('0.000000000000000000000',Decimal(0),0),('1_000',None,4),(' 1',None,4),('+inf',None,5),('1.230000000000000000000',Decimal('1.23'),0)]:
    ck('independent_tuple_boundary_'+token,oracle.parse(token,base)==(value,code))
for power,token,value,code in [(6,'1e51',Decimal('1e57'),0),(6,'1e52',None,11),(6,'1e-24',Decimal('1e-18'),0),(6,'1e-25',None,6),(3,'1e-21',Decimal('1e-18'),0),(3,'1e-22',None,6),(-2,'12.5',Decimal('0.125'),0),(-2,'1e-16',Decimal('1e-18'),0),(-2,'1e-17',None,6)]:
    ck('scale_boundary_'+str(power)+'_'+token,oracle.parse(token,{**base,'scale_power10':power})==(value,code))
ck('negative_zero_sign_preserved',oracle.parse('-0',base)[0].as_tuple().sign==1)
for token,value,code in [('Y',True,0),('N',False,0),('true',None,8),('y',None,8),('1',None,8),('NA',None,8),('',None,2),(None,None,1)]:
    ck('strict_bool_'+str(token),oracle.parse(token,{'kind':'bool'})==(value,code))
ck('notapplicable_explicit_only',oracle.parse('N/A',{'kind':'text','not_applicable':True})==(None,3) and oracle.parse('N/A',{'kind':'text'})==('N/A',0))
rejected('unconfirmed_unit_does_not_infer_conversion',lambda:oracle.parse('1',{**base,'scale_power10':6,'conversion_confirmed':False}),ValueError)
rejected('native_ID_kind_not_coerced',lambda:oracle.parse('001',{'kind':'native_id'}),ValueError)
rejected('non_string_source_rejected',lambda:oracle.parse(1,base),TypeError)
rejected('bad_decimal_metadata',lambda:oracle.parse('1',{**base,'decimal_precision':True}),ValueError)
rejected('unsupported_domain_rejected',lambda:oracle.domain(Decimal(1),[{'check':'guess_unit'}]),ValueError)
rejected('float_bound_rejected',lambda:oracle.domain(Decimal(1),[{'check':'range','max':1.1}]),ValueError)
rejected('reversed_bound_rejected',lambda:oracle.domain(Decimal(1),[{'check':'range','min':'2','max':'1'}]),ValueError)
ck('explicit_future_spec_rules_win',oracle.rules_for({'semantic_count_int64_target':True,'domain_checks':[{'check':'integral'}]})==[{'check':'integral'}])
ck('explicit_empty_future_rules_not_silently_augmented',oracle.rules_for({'semantic_count_int64_target':True,'domain_checks':[]})==[])
ck('security_enum_domain_separate_from_parse',oracle.evaluate('ZZZ',{'kind':'text','allowed_codes':['SHR','PUT']},rules=[{'check':'allowed_codes','values':['SHR','PUT']}])==oracle.Result('ZZZ',10,4,(1002,)))
# Metadata CLI accepts unknown JSON layouts ONLY as opaque bindings; no guessed A locations.
with tempfile.TemporaryDirectory(dir=P,prefix='artificial_metadata_') as tmp:
    root=Path(tmp);(root/'unknown_layout').mkdir()
    paths=[root/'unknown_layout'/x for x in ['shape.json','checkpoint.json','commit_evidence.json']]
    for i,p in enumerate(paths):p.write_text(json.dumps({'ARTIFICIAL_FIXTURE':True,'opaque_key_'+str(i):i}))
    real_read=Path.read_bytes
    reads=[]
    def tracked(path):
        reads.append(str(path));assert path.suffix=='.json';return real_read(path)
    with patch.object(Path,'read_bytes',tracked):
        result=oracle.bind_release(root,paths[0],paths[1],[paths[2]])
    cmd=[sys.executable,'-B',str(P/'oracle.py'),'--root',str(root),'--spec',str(paths[0]),'--state',str(paths[1]),'--receipt',str(paths[2])]
    run=subprocess.run(cmd,capture_output=True,text=True)
    ck('actual_metadata_CLI_exit0',run.returncode==0,run.stderr)
    ck('actual_metadata_CLI_opaque_binding',json.loads(run.stdout)['layout_semantics_validated'] is False)
    (P/'metadata_CLI_fixture_receipt.json').write_text(json.dumps({'ARTIFICIAL_INPUTS_ONLY':True,'argv':cmd,'exit':run.returncode,'stdout':json.loads(run.stdout),'stderr':run.stderr,'temporary_fixture_paths_removed_after_test':True},ensure_ascii=False,indent=2)+'\n')
    ck('only3explicit_JSON_metadata_read',len(reads)==3 and set(reads)==set(map(str,paths)))
    ck('opaque_layout_not_claimed_verified',result['layout_semantics_validated'] is False and result['body_reads']==0)
    ck('future_release_waits_explicitly','WAIT_FROZEN_PILOT' in result['status'])
    rejected('no_implicit_receipts',lambda:oracle.bind_release(root,paths[0],paths[1],[]),ValueError)
    rejected('duplicate_metadata_paths',lambda:oracle.bind_release(root,paths[0],paths[1],[paths[1]]),ValueError)
    body=root/'not_data.parquet';body.write_bytes(b'ARTIFICIAL_NOT_REAL_PARQUET')
    rejected('body_path_refused_before_open',lambda:oracle.bind_release(root,body,paths[1],[paths[2]]),ValueError)
    with tempfile.TemporaryDirectory(dir=P,prefix='artificial_outside_')as outside:
        q=Path(outside)/'outside.json';q.write_text('{}')
        rejected('outside_root_metadata_refused',lambda:oracle.bind_release(root,q,paths[1],[paths[2]]),ValueError)
getcontext().prec=old_prec
result={'version':oracle.VERSION,'status':'PASS_ARTIFICIAL_ORACLE_PREPARATION_WAIT_FROZEN_PILOT','created_at_utc':datetime.now(timezone.utc).isoformat(),'check_count':len(checks),'checks':checks,'accepted_holdings_fields':64,'count_domain_fields':16,'supported_scales':[6,3,0,-2],'decimal_test_context_precision':6,'config_binding':{'path':str(CONFIG),'bytes':CONFIG.stat().st_size,'sha256':hashlib.sha256(CONFIG.read_bytes()).hexdigest()},'original_body_or_RG_reads':0,'A_imports_or_writes':0,'native_identity_or_public_time_generated':False,'python':sys.executable,'python_version':sys.version,'real_pilot_QA':'NOT_RUN_WAIT_CONTROLLER_FROZEN_ROOT_SPEC_STATE_RECEIPTS'}
(P/'fixture_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:result[k]for k in ['status','check_count','accepted_holdings_fields','count_domain_fields','original_body_or_RG_reads']}))
