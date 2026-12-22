"""No formula: actual import/request guards plus source/retention/projection contracts."""
from daily6_recovery_context import *
import builtins,dis,io

def main():
 p=doc(H/'PLAN.json');failed_prefix();runner,checker=bound()
 assert Path(sys.modules['support'].__file__).resolve()==PIPE/'other39_production/support.py'
 src=PIPE/'other39_production/check.py';fn=next(n for n in ast.parse(src.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='compare')
 # Verify all six adaptation sites exist independently of running the producer.
 sites=dict(gold=sum(isinstance(n,ast.Expr)and 'oracle_covers_each_definition'in ast.unparse(n)for n in fn.body),owned=sum(isinstance(n,ast.With)and 'owned ='in ast.unparse(n)for n in fn.body),scheduler=sum(isinstance(n,ast.If)and ast.unparse(n.test)=="'PIPELINE_TASK_ID' in os.environ"for n in ast.walk(fn)),prior=sum(isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='prior_proof'for t in n.targets)for n in ast.walk(fn)),complete=sum(isinstance(n,ast.keyword)and n.arg=='complete'and isinstance(n.value,ast.Constant)and n.value.value is True for n in ast.walk(fn)),status=sum(isinstance(n,ast.keyword)and n.arg=='status'and isinstance(n.value,ast.Constant)and n.value.value=='passed'for n in ast.walk(fn)))
 assert set(sites.values())=={1},sites
 original=doc(Path(doc(OLD/'REQUEST.json')['plan']['path']));header=doc(Path(original['qual_index']['path']));import numpy as np
 with np.load(checked(original['qual_npz']),allow_pickle=False)as a:
  natives=a['native'].tolist();states=a['state'];dates=[x['observation_session']for x in header['appointments']];owned={int(n):[day for i,day in enumerate(dates)if states[i,j]==1]for j,n in enumerate(natives)if int(n)%64==50};owned={n:ds for n,ds in owned.items()if ds}
 assert len(owned)==38 and sum(map(len,owned.values()))*6==56640
 seen=set()
 for item in p['retained']:
  n=item['native'];expect=[(day,n,sid,'raw')for day in owned[n]for sid in runner.SOURCES];got=[]
  with gzip.open(checked(item['source']),'rb')as f:
   for line in f:
    r=json.loads(line);k=tuple(runner.key(r));assert k not in seen;seen.add(k);got.append(k)
  assert got==expect and len(got)==item['keys']
 assert len(seen)==20208
 q=doc(G/'other6_ordinary_execution_queue_v1/QUEUE.json')['tasks'];i=q.index(TASK);assert p['future_tasks']==q[i+1:]and len(p['future_tasks'])==318
 for task in p['future_tasks']:assert not(G/'other6_ordinary_execution_queue_v1/native'/task/'scheduler.launch.json').exists()
 cfg=doc(H/'config.json');pol=doc(H/'policy.json');assert cfg['tasks'][0]['command'][0]==doc(OLD/'config.json')['tasks'][0]['command'][0]and pol['state_dir']==str(H/'state')
 for n in ['run.py','entry.py','daily6_recovery_context.py']:compile((H/n).read_text(),str(H/n),'exec')
 result=dict(status='METADATA_IMPORT_GUARDS_AND_RETAINED_SCHEMA_PASS_NO_FORMULA',retained_natives=14,retained_keys=20208,new_natives=24,new_keys=36432,full_keys=56640,future_tasks=318,original_checker_adaptation_sites=sites,original_support_import=str(Path(sys.modules['support'].__file__)),prefix_independent_qa_executed=False,actual_production_started=False,all_keys_independent_arithmetic=False)
 print(json.dumps(result,ensure_ascii=False,indent=2));return result
if __name__=='__main__':main()
