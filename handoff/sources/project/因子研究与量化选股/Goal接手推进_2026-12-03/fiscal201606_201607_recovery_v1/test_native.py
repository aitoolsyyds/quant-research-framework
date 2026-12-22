"""Native receipt admission on synthetic metadata only; not real production/check evidence."""
from pathlib import Path
import tempfile,json,sys,importlib.util
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
v=b.load_file(H/'verify.py','_fiscal606607_verify_v1')

def reject(fn):
 try:fn()
 except (AssertionError,FileNotFoundError):return
 raise AssertionError('EXPECTED_NATIVE_REJECTION')

def main():
 fixture=H/'fixtures';fixture.mkdir(exist_ok=True);originalH=v.H
 with tempfile.TemporaryDirectory(dir=fixture)as d:
  v.H=Path(d);out=v.H/'new_output';out.mkdir();task=v.TASK;folder=v.H/'native'/task;folder.mkdir(parents=True);pid=99999999;identity=[pid,'fixture-only'];samplepin=dict(path='fixture-no-payload-read',bytes=1,sha256='fixture');months={'201606':382644,'201607':382806}
  spec=dict(new_output=str(out),source_attempt=samplepin,calculation_plan=dict(months={m:dict(total_keys=n)for m,n in months.items()}),retained={'201606':{str(n):{}for n in range(17)},'201607':{}},missing={'201606':list(range(17,64)),'201607':list(range(64))})
  (v.H/'RECOVERY_PLAN.json').write_text(json.dumps(dict(tasks={task:spec},policy=samplepin)))
  produced=dict(prepared_objects=709,prepared_bytes=350760923,months={m:dict(keys=n,buckets=[dict(bucket=i)for i in range(64)],retained_buckets=len(spec['retained'][m]),new_buckets=len(spec['missing'][m]))for m,n in months.items()});(out/'result.json').write_text(json.dumps(produced));made=dict(pid=pid,task=task,source_attempt=samplepin,policy=samplepin,result=v.pin(out/'result.json'));(out/'RECOVERY_PRODUCED.json').write_text(json.dumps(made))
  proof=dict(pid=pid,task=task,producer_pid=pid,result=made['result'],reports=[dict(period=m,status='PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES',effects=False,keys=n,independent_cases=2916,difference_count=0,all_keys_independent_arithmetic=False)for m,n in months.items()]);(out/'RECOVERY_INDEPENDENT_CHECK.json').write_text(json.dumps(proof))
  for kind in ['compute','check']:
   cap=(3 if kind=='compute'else 2)*(1<<30);launch=dict(pid=pid,identity=identity,argv=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(v.H/'recover.py'),kind,task],rss_cap=cap);e=dict(pid=pid,identity=identity,native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=100)
   lp=folder/(kind+'.launch.json');ep=folder/(kind+'.exit.json');lp.write_text(json.dumps(launch));ep.write_text(json.dumps(e));v.phase_evidence(kind)
   for key,value in [('native_exit',-15),('source','STATUS_JSON_ONLY'),('pid',99999998),('reason','RESOURCE_OR_TIME_LIMIT')]:ep.write_text(json.dumps(e|{key:value}));reject(lambda:v.phase_evidence(kind))
   ep.write_text(json.dumps(e));lp.write_text(json.dumps(launch|dict(argv=['wrong'])));reject(lambda:v.phase_evidence(kind));lp.write_text(json.dumps(launch))
  corrupted=produced.copy();corrupted['prepared_objects']=708;(out/'result.json').write_text(json.dumps(corrupted));reject(lambda:v.phase_evidence('compute'))
 v.H=originalH
 report=dict(status='SYNTHETIC_METADATA_NATIVE_ADMISSION_POSITIVE_AND11_NEGATIVES_PASS',real_native_launched=False,factor_calls=0,does_not_certify_actual_producer_or_checker=True)
 target=H/'TEST_NATIVE.json'
 if target.exists():assert json.loads(target.read_text())==report
 else:target.write_text(json.dumps(report,indent=2)+'\n')
 print('SYNTHETIC_METADATA_RECEIPT_GUARDS_PASS_NOT_REAL_NATIVE')
if __name__=='__main__':main()
