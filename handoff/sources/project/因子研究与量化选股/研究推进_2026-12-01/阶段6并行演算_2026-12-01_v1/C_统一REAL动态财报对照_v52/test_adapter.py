"""Only invented metadata/values; no producer results."""
from pathlib import Path
import types,json,hashlib,os,resource,sys
from adapter import adapt_old
H=Path(__file__).resolve().parent;P=H.parent/'C_统一REAL结果对照_v51/compare_only.py'
core=types.ModuleType('core');exec(compile(P.read_bytes(),str(P),'exec'),core.__dict__)
def main():
 checks=[]
 def ok(name,b):
  assert b,name;checks.append(name)
 def bad(name,fn):
  try:fn()
  except (ValueError,KeyError,TypeError):checks.append(name);return
  raise AssertionError(name)
 spec={'source_entry':{'name':'public_fixture'},'strict_four_quarters':True,'dimensions':['ARY','ARQ'],'style':'fixture','model':'fixture'}
 provenance={'accepted_spec_sha256':hashlib.sha256(json.dumps(spec,ensure_ascii=False,sort_keys=True).encode()).hexdigest(),'source_name':'public_fixture','strict_four_quarters':True,'dimensions':['ARY','ARQ'],'style':'fixture','model':'fixture'}
 record=dict(source_id='PUBLIC:FIN',source_version={'public':'1'},project_version='TEST_ONLY',parameters={'component':'demo'},components=['raw_exact'],kind='rational_exact',family='FISCAL162')
 row=dict(source_id='PUBLIC:FIN',security_id='SHARADAR:123',source_version={'public':'1'},project_version='TEST_ONLY',parameters=provenance,raw_exact='1/3',raw_numerator='1',raw_denominator='3',raw_kind='rational_exact',state='FINITE',reason=[],latest_input_available_at='2020-12-31T21:00:01Z',signal_available_at='2021-01-04T21:00:00Z',period_id='202012',origin='REAL',output_unit='DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO')
 r=adapt_old(row,'FISCAL162',record,spec,core)
 ok('provenance_not_formula_parameters',r['parameters']=={'component':'demo'}and r['projection_proof']['legacy_provenance_parameters_verified'])
 ok('exact_fraction',r['raw']==core.Fraction(1,3))
 bad('wrong_spec_hash',lambda:adapt_old(dict(row,parameters=dict(provenance,accepted_spec_sha256='0'*64)),'FISCAL162',record,spec,core))
 bad('numerator_conflict',lambda:adapt_old(dict(row,raw_numerator='2'),'FISCAL162',record,spec,core))
 bad('wrong_source',lambda:adapt_old(dict(row,source_id='OTHER'),'FISCAL162',record,spec,core))
 z=dict(row,raw_exact=None,state='SOURCE_NULL');r=adapt_old(z,'FISCAL162',record,spec,core);ok('null_not_zero',r['raw']is None and r['raw_kind']=='rational_exact')
 z=dict(row,raw_exact='0',raw_numerator='0');ok('exact_zero',adapt_old(z,'FISCAL162',record,spec,core)['raw']==0)
 rec=dict(record,source_id='PUBLIC:CS',family='DYNAMIC34',kind='float64',components=['raw'],parameters={'n':3})
 cs=dict(source_id='PUBLIC:CS',source_version='{"public":"1"}',project_version='TEST_ONLY',security_id='SHARADAR:123',period_id='2020-12-31',research_score_period='202012',origin='REAL',raw=0.25,scalar_kind='float64',status='VALID',reasons='[]',latest_input_available_at='2020-12-31T21:00:01Z',signal_available_at='2021-01-04T21:00:00Z')
 r=adapt_old(cs,'DYNAMIC34',rec,None,core);ok('parquet_json_metadata',r['source_version']=={'public':'1'}and r['reason']==[])
 ok('fixed_params_and_component_explicit',set(r['bound_fields'])=={'parameters','component_id'})
 ok('score_period_not_daily_endpoint',r['period_id']=='202012')
 bad('bad_json_reason',lambda:adapt_old(dict(cs,reasons='"a"'),'DYNAMIC34',rec,None,core))
 bad('multi_component_omission',lambda:adapt_old(cs,'DYNAMIC34',dict(rec,components=['x','y']),None,core))
 bad('future_unbound_period',lambda:adapt_old(dict(cs,research_score_period='202101'),'DYNAMIC34',rec,None,core))
 bad('unknown_status',lambda:adapt_old(dict(cs,status='FINITE_UNKNOWN_PLUGIN'),'DYNAMIC34',rec,None,core))
 print(json.dumps({'checks':len(checks),'names':checks,'pid':os.getpid(),'exit':0,'real_body_reads':0}),flush=True)
 (H/'public_test_result.json').write_text(json.dumps({'checks':len(checks),'names':checks,'pid':os.getpid(),'exit':0,'real_body_reads':0},indent=2)+'\n')
if __name__=='__main__':main()
