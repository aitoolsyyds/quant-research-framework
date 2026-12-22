"""Finalboundedbenchmarkreceipt;excludeisolatedruntime/bulkdatafromunnecessaryhashwalk."""
import json,os,sys,shlex,subprocess,platform,hashlib
from pathlib import Path
import pandas as pd,pyarrow.parquet as pq,pyarrow.ipc as ipc
from prepare import OUT,put,sha
parent=json.loads((OUT.parent/'manifest.json').read_text());assert all(Path(p).stat().st_size==v['bytes']and sha(p)==v['sha256']for p,v in parent['files'].items())
inputs=json.loads((OUT/'input_cache_manifest.json').read_text());assert inputs['original_rowgroups_read']==4 and len(inputs['source_receipts'])==4
for ds in inputs['datasets']:assert sha(ds['path'])==ds['sha256'] and len(ipc.open_file(ds['path']).read_all())==ds['rows']
for source in inputs['source_receipts']:
 p=Path(source['source']);assert p.stat().st_size==source['source_bytes']and p.stat().st_mtime_ns==source['source_mtime_ns']
gold=json.loads((OUT/'golden_manifest.json').read_text());assert all(sha(d['oracle_path'])==d['oracle_sha256']for d in gold['datasets'])
formal=json.loads((OUT/'formal_runs.json').read_text());assert formal['status']=='PASS_ALL_40_EQUIVALENT_RUNS'and len(formal['runs'])==40
for path,value in formal['harness_sha256'].items():assert sha(path)==value,'frozenharnesschanged'
assert all(r['status']=='PASS'and r['rows']==214436 and r['worker_exit_code']==0 for r in formal['runs'])
# Everyreportedoutputstillhasactualfooter/bytes;do not rehash~GBnewbenchmarkfiles.
outputs=[]
for root,dirs,files in os.walk(OUT):
 dirs[:]=[d for d in dirs if d not in {'runtime','wheels','__pycache__'}]
 for name in files:
  path=Path(root)/name
  if path.suffix=='.parquet':
   f=pq.ParquetFile(path);outputs.append({'path':str(path),'bytes':path.stat().st_size,'mtime_ns':path.stat().st_mtime_ns,'rows':f.metadata.num_rows,'row_groups':f.num_row_groups})
put('output_footer_inventory.json',{'files':outputs,'file_count':len(outputs),'bytes':sum(p['bytes']for p in outputs),'no_new_bulk_hashpass':True,'values_verified_at_run_time':'all40runsfullroundtripagainstexactoracle;layout10fullroundtrips','footer_readback_after_runs':True})
representatives={}
for runid in ['formal_strict76_r5_arrow_duck_qc','formal_layered128_r5_arrow_duck_qc']:
 for p in (OUT/'runs'/runid).glob('*.parquet'):representatives[str(p)]={'sha256':sha(p),'bytes':p.stat().st_size}
put('representative_output_hashes.json',representatives)
# Bindcorrectness/repetitionandhands-offproductionownership.
enginegroups={}
for r in formal['runs']:enginegroups[(r['mode'],r['engine'])]=enginegroups.get((r['mode'],r['engine']),0)+1
assert len(enginegroups)==8 and set(enginegroups.values())=={5}
assert json.loads((OUT/'layout_results.json').read_text())['status']=='PASS_10_INTERLEAVED_LAYOUT_ROUNDTRIPS'
put('validation.json',{'status':'PASS_BOUNDED_BENCHMARK_NOT_PRODUCTION_CLEANING','four_original_rowgroups_cachedonce':True,'input_cache_hashes_unchanged':True,'all40fullsemanticcomparison_pass':True,'each8engine_modegroups_has5runs':True,'SQLandPolarsactualexecution_notplans':True,'wide_fixture_cells_preserved':5,'native76unsupported_recorded':True,'unsafe_truncating_casts_not_speedwinners':True,'profiled_runs_excluded':True,'layout10roundtrips_pass':True,'source_ordinals_legal_duplicates_NA_date_no_timezone_flags_preserved':True,'parent_frozen_30files_unchanged':True,'Aproduction_orcatalog_written':False,'dependency_isolated_scope':'officialpolars2.2.0+runtimeonly,alreadyverifiedwheelhash;noexistingenvinstall','old_global_contract_changed':False,'allmarket_precision_or_performance_certified':False})
commands=[]
for r in formal['runs']:
 commands.append({'run_id':r['run_id'],'child_pid':r['pid'],'argv':[sys.executable,str(OUT/'bench_worker.py'),'--engine',r['engine'],'--mode',r['mode'],'--run-id',r['run_id'],'--threads',str(r['threads']),'--batch',str(r['batch_rows'])],'command_evidence':'deterministicfrozenlaunchfunction+savedactualrunargs/PID/stdout;notinferredmodelprose','exit_code':r['worker_exit_code']})
put('executed_commands.json',{'cwd':'/Users/LOCAL_USER/Documents/项目/量化研究','formal_workers':commands,'main_commands':[str(OUT/n)for n in ['prepare.py','golden.py','run_comparison.py','layout_comparison.py','summarize.py','finalize_benchmark.py']],'python':sys.executable,'environment':'PYTHONDONTWRITEBYTECODE=1;Polarsworkerthreadcount=2;ArrowCPU2/IO1;Duckthreads2','install':'pipdownload officialindex onlybinarypolars==2.2.0 toownwheels;pipinstall --no-index --no-compile --target ownruntime onlythatwheelset','source_reads':'prepare only4rowgroups;allworker/sourcecodepathsrecorded','subprocess_startup_outside_main_measure_but_launch_wall_recorded':True})
active=[];scripts={'prepare.py','golden.py','run_comparison.py','bench_worker.py','layout_comparison.py','summarize.py'}
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,command='],text=True).splitlines():
 x=line.strip().split(None,2)
 if len(x)!=3:continue
 try:args=shlex.split(x[2])
 except ValueError:continue
 if args and Path(args[0]).name.startswith('python')and any(Path(a).name in scripts and str(OUT)in str(Path(a).resolve())for a in args[1:])and int(x[0])!=os.getpid():active.append({'pid':int(x[0]),'command':x[2]})
assert not active
now=pd.Timestamp.now(tz='Australia/Melbourne').isoformat();put('delivery_readback.json',{'status':'PASS','time':now,'owned_active_processes':active,'method':'liveps actualPython+ownedscriptpath;allrecordedexecsessionsreturned','originalsource_rowgroup_limit':4,'no_private_data_sent_to_models':True,'no_production_implementation_byB':True,'artifact_hash_scope':'controlfiles/cache/oracles/representativeoutputs;allothertrialParquetstat/footer+actualrunvaluevalidation;isolatedruntime/wheels excludedwalk','parent_original_inventory_manifest_and30files_unchanged':True})
put('task_scope.json',{'time':now,'status':'DELIVERED_PENDING_CONTROLLER_ACCEPTANCE','objective':'boundedrealengine/precision/storagecomparisononly','original_authorization':'controllerengine_comparison_v1 fourRG/fiveinterleaved/novalue-losing shortcut','amendments':['Polars2.2.0officialwheelisolatedtargetauthorized','metadata/layout andfooterfragmentcount onexistingcacheallowed','AownsproductionG0/G1;Bdoesnoteditkernel/catalog'],'prior_no_install_rule':'supersededonlyforisolatedauthorizedPolarswheels;allotherdependenciesunchanged','native_models':'nojobneededornamed','forbidden_unchanged':['full-source rescan','paiddataexternaltransfer','factor/score/IC/label/backtest','productioncontractchange','otherdirectorywrites'],'remaining':'independentcontrollerreview;no nextjob startsautomatically'})
with (OUT/'operations.jsonl').open('a')as f:f.write(json.dumps({'time':now,'actor':'B-enginecomparison','event':'deliveredactualbenchmark','result':'PASS_BOUNDED_SEMANTICS_AND_MEASUREMENTS','facts':['4originalRGcachedonce','40engineformalpasses','10layoutformalpasses','Polarsfixedofficialwheelsisolated','parentfrozenunchanged'],'evidence':['formal_runs.json','performance_summary.json','precision_equivalence.json','layout_results.json','dependency_receipt.json','validation.json'],'not_production':True},ensure_ascii=False)+'\n')
files={}
for root,dirs,names in os.walk(OUT):
 dirs[:]=[d for d in dirs if d not in {'runtime','wheels','__pycache__'}]
 for name in names:
  p=Path(root)/name
  if p.name=='manifest.json':continue
  if p.suffix in {'.parquet','.arrow','.pstats'}:continue
  files[str(p)]={'sha256':sha(p),'bytes':p.stat().st_size}
put('manifest.json',{'version':'engine-comparison-v1','status':'PASS_BOUNDED_BENCHMARK_PENDING_CONTROLLER','benchmark_complete':True,'global_data_cleaning_complete':False,'control_files':files,'input_binding':'input_cache_manifest.json','golden_binding':'golden_manifest.json','data_output_binding':'output_footer_inventory.json +runfullvaluechecks+representative_output_hashes.json','runtime_binding':'dependency_receipt.json officialwheelSHAs','runtime_and_wheels_excluded_fromwalk':True,'original_RG_reads':4,'formal_engine_runs':40,'layout_runs':10,'formal_semantic_failures':0,'native_unsafe_casts_disqualified':True,'source_fullscans':0,'old_source_GB_hashes':0,'external_model_jobs':0,'time':now,'next':'controlleracceptancebeforeanyproductionchange'})
assert all(Path(p).stat().st_size==v['bytes']and sha(p)==v['sha256']for p,v in json.loads((OUT/'manifest.json').read_text())['control_files'].items())
print(json.dumps({'status':'PASS_BOUNDED_BENCHMARK_PENDING_CONTROLLER','original_RGs':4,'formal_engine_runs':40,'layout_runs':10,'output_Parquet_files':len(outputs),'activejobs':0,'entry':str(OUT/'REVIEW.md')},ensure_ascii=False))
