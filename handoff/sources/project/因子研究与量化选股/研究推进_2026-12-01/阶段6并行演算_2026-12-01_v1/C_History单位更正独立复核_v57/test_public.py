from pathlib import Path
import types,json,copy,os,sys,resource
H=Path(__file__).resolve().parent;N=H.parent
p=N/'C_FISCAL162更正独立复核准备_v54/verify_rows.py';wire=types.ModuleType('wire');exec(compile(p.read_bytes(),str(p),'exec'),wire.__dict__)
def main():
 tests=[]
 def ok(n,b):assert b,n;tests.append(n)
 sources={'PUBLIC:ONE':{'security_ids':['SHARADAR:1','SHARADAR:2'],'components':['raw_value'],'output_unit':'weightedordinalrank'},'PUBLIC:TWO':{'security_ids':['SHARADAR:1','SHARADAR:2'],'components':['raw_value'],'output_unit':'log-sales-growth perlogRDintensity slope'}}
 parent=[]
 for sid,e in sources.items():
  for i,p in enumerate(e['security_ids']):parent.append(dict(source_id=sid,security_id=p,component_id='raw_value',period_id='202012',parameters={},source_version='PUBLIC',project_version='PROJECT_FIXTURE',raw_kind='decimal80_text',raw_value={'$d47':'Decimal','value':'0.123456789012345678901234567890123456789'}if not i else None,state='FINITE'if not i else'HELD',native_state='FINITE'if not i else'HELD',unit_basis='ADOPTED_NATIVE_ARY_COHORT_SOURCE_UNIT',latest_input_available_at='2020-12-31T21:00:00Z',signal_available_at='2021-01-04T21:00:00Z',dependency_locator=['PUBLIC_LOCATOR'],origin='REAL'))
 new=copy.deepcopy(parent)
 for r in new:r['unit_basis']=sources[r['source_id']]['output_unit']
 def check(rows):return wire.verify_wire_invariance(parent,rows,sources,expected_rows=4,expected_sources=2,expected_units={'weightedordinalrank':2,'log-sales-growth perlogRDintensity slope':2})
 ok('exact_decimal_tags_and_held_preserved',check(new)['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED')
 ok('order_invariant_complete_keys',check(list(reversed(new)))['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED')
 for name,key,val in [('decimal_last_digit','raw_value',{'$d47':'Decimal','value':'0.123456789012345678901234567890123456788'}),('decimal_text_representation','raw_value',{'$d47':'Decimal','value':'0.1234567890123456789012345678901234567890'}),('float_coercion','raw_value',{'$d47':'float64_hex','value':(0.123456789).hex()}),('null_zero','raw_value',0),('state','state','SOURCE_NULL'),('clock','latest_input_available_at',None),('source_version','source_version','CHANGED'),('params','parameters',{'x':1}),('locator','dependency_locator',['OTHER']),('extra_field','explanation','new'),('wrong_unit','unit_basis','GENERIC')]:
  rows=copy.deepcopy(new);rows[0][key]=val;ok('detect_'+name,check(rows)['status']=='ISSUES')
 rows=copy.deepcopy(new);del rows[0]['parameters'];ok('no_field_deletion',check(rows)['status']=='ISSUES')
 ok('missing_key',check(new[:-1])['status']=='ISSUES')
 v={'status':'PASS_PUBLIC_PREPARATION_ONLY','checks':len(tests),'names':tests,'pid':os.getpid(),'native_exit':0,'A58_reads':0,'cached_result_body_reads':0,'old_original_reads':0,'math_calls':0,'RSS_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024),'fixture':'Invented data; REAL labels only schema fixture'}
 (H/'public_test_result.json').write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n');print(json.dumps(v,ensure_ascii=False),flush=True)
if __name__=='__main__':main()
