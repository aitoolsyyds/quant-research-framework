"""Exact63-row preservation and legitimate native representation regressions;no new source scan."""
import hashlib,json,sys,importlib.util
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np,pandas as pd
from adapter import prepare_sources,calculate_size_diagnostics,INTERFACE_VERSION
OUT=Path(__file__).resolve().parent;OLD=OUT.parent/'size_adapter_v1'
checks={}
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,d):(OUT/n).write_text(json.dumps(d,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def check(n,b):assert bool(b),n;checks[n]=True

def main():
 frozen={str(p):sha(p) for p in OUT.parent.iterdir() if p.is_file()}
 for sub in ['size_adapter_v1','industry_size_readiness_v1','full_daily_v1','frequency_v1','technical_v1']:
  frozen.update({str(p):sha(p) for p in (OUT.parent/sub).iterdir() if p.is_file()})
 frozen[str(OUT.parent/'full_daily_v1/store/manifest.json')]=sha(OUT.parent/'full_daily_v1/store/manifest.json')
 put('prior_frozen_bindings.json',frozen)
 policy=json.loads((OLD/'policy.json').read_text());receipt=json.loads((OLD/'execution_receipt.json').read_text())
 for item in receipt['input_bindings']:check('existing_case_binding_'+Path(item['path']).name,sha(item['path'])==item['sha256'])
 prices=pd.read_parquet(receipt['inputs'][0]);shares=pd.read_parquet(receipt['inputs'][1]);vendor=pd.read_parquet(receipt['inputs'][2])
 cal=pd.read_csv(receipt['inputs'][3]).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
 cohort=prices[['permaticker','ticker']].drop_duplicates().sort_values('permaticker').reset_index(drop=True)
 vendor=vendor.loc[vendor.permaticker.isin(cohort.permaticker)].copy()
 original=pd.read_parquet(OLD/'size_diagnostics.parquet');clocks=original.score_at.drop_duplicates().tolist()
 prepared=prepare_sources(vendor,shares,prices,cal)
 actual=calculate_size_diagnostics(*prepared,cal,cohort,clocks,policy)
 spec=importlib.util.spec_from_file_location('frozen_v1_regression_reference',OLD/'adapter.py');oldmodule=importlib.util.module_from_spec(spec);spec.loader.exec_module(oldmodule)
 old_raw=oldmodule.calculate_size_diagnostics(*prepared,cal,cohort,clocks,policy)
 pd.testing.assert_frame_equal(old_raw,actual,check_exact=True,check_dtype=True)
 check('raw_v1_and_guarded_outputs_exact',True)
 check('all63_rows_all_columns_exact',len(actual)==len(original)==63)
 actual.to_parquet(OUT/'size_diagnostics.parquet',index=False)
 reread=pd.read_parquet(OUT/'size_diagnostics.parquet');pd.testing.assert_frame_equal(original,reread,check_exact=True,check_dtype=True)
 check('saved63_rows_exact_readback',True)
 check('all_result_keys_unique',not actual.duplicated(['security_id','score_at']).any())
 check('policy_bytes_unchanged',sha(OLD/'policy.json')==receipt['policy_sha256'])
 # These exact representations identify the same native IDs;all must yield unchanged63 outputs.
 for name,convert in [('canonical_integer_strings',lambda s:s.map(str)),('integral_numeric_floats',lambda s:s.astype('float64'))]:
  v,s,p=[d.assign(permaticker=convert(d.permaticker)) for d in [vendor,shares,prices]]
  c=cohort.assign(permaticker=convert(cohort.permaticker))
  for d in [v,s,p,c]:d['security_id']=d.permaticker.map(lambda x:'SHARADAR:'+str(int(x)))
  typed=calculate_size_diagnostics(*prepare_sources(v,s,p,cal),cal,c,clocks,policy)
  pd.testing.assert_frame_equal(old_raw,typed,check_exact=True,check_dtype=True)
  check(name+'_63_rows_exact',True)
 check('frozen_all_previous_files',all(sha(p)==h for p,h in frozen.items()))
 put('regression_validation.json',{'status':'PASS','checks':checks,'total_checks':len(checks),'rows':len(actual),'columns':len(actual.columns),
  'equality':'all columns,all63 rows,exact values and dtypes,including missing values and source dates/ages/times',
  'policy_changed':False,'engine_version_in_output_unchanged':True,'interface_version':INTERFACE_VERSION,
  'new_source_scan':False,'inputs':'reuse prior small-case inputs only','D_modified':False})
 put('execution_receipt.json',{'interface_version':INTERFACE_VERSION,'command':f'.venv-qlib/bin/python -B "{__file__}"',
  'code_bindings':{str(p):sha(p) for p in [OUT/'adapter.py',OUT/'test_boundary.py',Path(__file__),OLD/'adapter.py',OUT.parent/'adapter.py']},
  'policy_path':str(OLD/'policy.json'),'policy_sha256':sha(OLD/'policy.json'),'original_output_path':str(OLD/'size_diagnostics.parquet'),
  'original_output_sha256':sha(OLD/'size_diagnostics.parquet'),'reused_input_bindings':receipt['input_bindings'],
  'new_sources_read':False,'engine_changed':False,'additional_delegation':False})
 print(json.dumps({'status':'PASS','checks':len(checks),'rows':len(actual),'columns':len(actual.columns),'exact_output_equality':True,'prior_frozen':True}))
if __name__=='__main__':main()
