"""Invented raw-wire rows only. Not 810 REAL acceptance."""
from pathlib import Path
from copy import deepcopy
import json,os,resource,sys
from verify_rows import verify_wire_invariance
H=Path(__file__).resolve().parent

def main():
    bindings={'PUBLIC:RATIO':{'security_ids':['SHARADAR:1','SHARADAR:2'],'components':['raw_exact'],'output_unit':'DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO'},'PUBLIC:DAYS':{'security_ids':['SHARADAR:1','SHARADAR:2'],'components':['raw_exact'],'output_unit':'DAYS'}}
    parent=[]
    for sid,b in bindings.items():
        for i,pid in enumerate(b['security_ids']):
            parent.append(dict(source_id=sid,security_id=pid,component_id='raw_exact',period_id='202012',source_version='PUBLIC_ONLY',project_version='SYNTHETIC_TEST',origin='REAL',parameters={'demo':'fixture'},unit_basis='BOUND_SOURCE_COMPONENT_UNITS',state='FINITE'if i==0 else'HELD',native_state='FINITE'if i==0 else'HELD',raw_kind='rational_exact',raw_value={'$d47':'Fraction','numerator':1,'denominator':3}if i==0 else None,latest_input_available_at='2020-12-31T21:00:00Z',signal_available_at='2021-01-04T21:00:00Z',reason_codes=[]))
    corrected=deepcopy(parent)
    for row in corrected:row['unit_basis']=bindings[row['source_id']]['output_unit']
    def call(rows):return verify_wire_invariance(parent,rows,bindings,expected_rows=4,expected_sources=2,expected_units={'DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO':2,'DAYS':2})
    tests=[]
    def ok(name,condition):assert condition,name;tests.append(name)
    ok('nonconstant_exact_fraction_null_held_unit_only',call(corrected)['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED')
    ok('output_order_permutation',call(list(reversed(corrected)))['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED')
    for name,field,value in [('value','raw_value',{'$d47':'Fraction','numerator':2,'denominator':3}),('exact_to_float','raw_value',{'$d47':'float64_hex','value':(1/3).hex()}),('state','state','SOURCE_NULL'),('clock','latest_input_available_at','2021-01-04T22:00:00Z'),('version','project_version','OTHER'),('params','parameters',{'changed':1}),('type','raw_kind','float64'),('zero_null','raw_value',0),('new_field','new_field',True),('unit','unit_basis','DAYS'),('security','security_id','SHARADAR:999')]:
        rows=deepcopy(corrected);rows[0][field]=value;ok('reject_'+name,call(rows)['status']=='ISSUES')
    rows=deepcopy(corrected);del rows[0]['reason_codes'];ok('field_deletion',call(rows)['status']=='ISSUES')
    ok('missing_key',call(corrected[:-1])['status']=='ISSUES');ok('extra_duplicate',call(corrected+[corrected[0]])['status']=='ISSUES')
    result={'status':'PASS_PUBLIC_PREPARATION_ONLY','pid':os.getpid(),'native_exit':0,'checks':len(tests),'names':tests,'REAL_body_reads':0,'old_result_body_reads':0,'A55_reads':0,'RSS_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024),'fixture_note':'Invented data use REAL origin solely to test wire; not actual REAL outputs'}
    (H/'public_test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False),flush=True)
if __name__=='__main__':main()
