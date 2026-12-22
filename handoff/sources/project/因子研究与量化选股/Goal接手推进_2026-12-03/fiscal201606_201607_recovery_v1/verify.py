"""Read-only exact-source/old-commit/native evidence admission; no producer or oracle calls."""
from pathlib import Path
from hashlib import sha256
import json,sys,sqlite3,importlib.util
H=Path(__file__).resolve().parent;PIPE=H.parents[1]/'本地自动流水线_2026-12-03';TASK='fiscal162.201606.201607'
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
b.guard_original_imports();sys.path.insert(0,str(PIPE/'scheduler_v2'));process_identity=b.load_file(PIPE/'scheduler_v2/processes.py','_fiscal606607_processes_v1').process_identity

def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(r):
 p=Path(r['path']);assert p.resolve()==p and pin(p)==r,'IMMUTABLE_CANONICAL_PIN';return p

def no_pipeline_owner():
 with sqlite3.connect((PIPE/'runtime/state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True)as db:
  db.row_factory=sqlite3.Row;rows=[dict(r)for r in db.execute('SELECT * FROM tasks')]
  assert not[r for r in rows if r['state']in ['running','checking']],'PIPELINE_ACTIVE_TASKS'
  owner=db.execute("SELECT value FROM settings WHERE key='owner'").fetchone()
  if owner:
   owner=json.loads(owner[0]);assert process_identity(owner['pid'])is None,'LIVE_PIPELINE_OWNER'
 return rows

def preflight():
 ctl=json.loads((H/'RECOVERY_PLAN.json').read_text())
 for r in ctl['source_pins']+json.loads((H/'CODE_RELEASE.json').read_text())['pins']:checked(r)
 record=ctl['tasks'][TASK];assert record['periods']==['201606','201607']and record['new_output']==str(H/'runs'/('recovery.'+TASK))
 assert set(record['retained']['201606'])==set(map(str,range(17)))and not record['retained']['201607']and record['missing']=={'201606':list(range(17,64)),'201607':list(range(64))}
 for month,refs in record['retained'].items():
  for bucket,ref in refs.items():
   c=json.loads(checked(ref).read_text());assert c['bucket']==int(bucket)and c['period']==month
   for member in c['files'].values():checked(member)
 oldexit=json.loads(checked(ctl['failed_exit']).read_text());assert oldexit['native_exit']==-15 and oldexit['reason'].startswith('OUTPUT_MEASUREMENT_ERROR NONCANONICAL_PATH ')
 for pid in [oldexit['supervisor_pid'],oldexit['adapter_pid']]:assert process_identity(pid)is None,'OLD_PROCESS_LIVE'
 rows=no_pipeline_owner();r=next(r for r in rows if r['id']==TASK);assert r['state']=='failed'and r['identity']==ctl['original_task_identity']and r['reason']==oldexit['reason'],'ORIGINAL_FAILED_SLOT_DRIFT'
 return ctl

def phase_evidence(kind):
 assert kind in ['compute','check'];folder=H/'native'/TASK;e=json.loads((folder/(kind+'.exit.json')).read_text());l=json.loads((folder/(kind+'.launch.json')).read_text());ctl=json.loads((H/'RECOVERY_PLAN.json').read_text());out=Path(ctl['tasks'][TASK]['new_output']);name='RECOVERY_PRODUCED.json'if kind=='compute'else'RECOVERY_INDEPENDENT_CHECK.json';r=json.loads((out/name).read_text())
 assert e['pid']==l['pid']==r['pid']and e['identity']==l['identity']and e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None
 assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(H/'recover.py'),kind,TASK]and l['rss_cap']==(3 if kind=='compute'else 2)*(1<<30)and e['peak_sampled_rss']<=l['rss_cap']
 assert process_identity(e['pid'])is None,'NATIVE_NOT_GONE'
 assert r['task']==TASK
 if kind=='compute':
  assert r['source_attempt']==ctl['tasks'][TASK]['source_attempt']and r['policy']==ctl['policy']
  produced=json.loads(checked(r['result']).read_text());assert produced['prepared_objects']==709 and produced['prepared_bytes']==350760923 and set(produced['months'])=={'201606','201607'}
  for month,month_result in produced['months'].items():
   spec=ctl['tasks'][TASK];assert month_result['keys']==spec['calculation_plan']['months'][month]['total_keys']and len(month_result['buckets'])==64 and {x['bucket']for x in month_result['buckets']}==set(range(64))and month_result['retained_buckets']==len(spec['retained'][month])and month_result['new_buckets']==len(spec['missing'][month])
 if kind=='check':
  made=json.loads((out/'RECOVERY_PRODUCED.json').read_text());assert r['producer_pid']==made['pid']and r['result']==made['result']
  reports={x['period']:x for x in r['reports']};assert set(reports)=={'201606','201607'}and sum(x['keys']for x in reports.values())==765450
  for m,report in reports.items():assert report['status']=='PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES'and report['effects']is False and report['keys']==ctl['tasks'][TASK]['calculation_plan']['months'][m]['total_keys']and report['independent_cases']==2916 and report['difference_count']==0 and report['all_keys_independent_arithmetic']is False
 return dict(launch=pin(folder/(kind+'.launch.json')),exit=pin(folder/(kind+'.exit.json')),result=pin(out/name))
