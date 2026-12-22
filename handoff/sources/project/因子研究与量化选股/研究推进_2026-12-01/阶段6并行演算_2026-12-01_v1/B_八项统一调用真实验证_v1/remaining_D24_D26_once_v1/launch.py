from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from collections import Counter
import sys,json,hashlib,os,time,resource,traceback
P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');N=P/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';H=N/'B_阶段6统一调用_v15';O=Path(__file__).resolve().parent
sys.path.insert(0,str(H))
from api import Registry,calculate_batch

def put(name,x):(O/name).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
authority=P/'因子研究与量化选股/中控/新中控接手_2026-12-01/八项统一调用真实缓存批次中控采用_v1.json';ap=pin(authority);assert ap['bytes']==2822 and ap['sha256']=='f93dedcf039d2c2601fb79a93b9e84214d181730d1088016c2766046ba3cc50f';a=json.loads(authority.read_text());r=Registry();calls=[]
for group in a['groups']:
 if group=='HT_MAMA_SHARED_FULL_STATE_V19':continue
 for sid,rec in r.data['records'].items():
  for rt in rec['routes']:
   if rt['kind']=='new8_shared'and rt['group']==group:
    calls.append(r.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key')))
assert {x['source_id']for x in calls}=={'OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility','OSAP:2026.10:FirmAge','OSAP:2026.10:FirmAgeMom'} and len(calls)==4
put('launch_receipt.json',dict(status='STARTED_NO_AUTOMATIC_RETRY',PID=os.getpid(),at=datetime.now(timezone.utc).isoformat(),python_executable=sys.executable,python_command=str(P/'.venv-qlib/bin/python'),authority=ap,scope=a['scope'],calls=calls,code_ready=pin(H/'CODE_READY.json'),launch=pin(Path(__file__)),metadata_IO='Control metadata reads are separate and not measured as total disk bytes; 48MiB only numerical payloads.'))
start=time.monotonic()
try:
 rows,receipts=calculate_batch(calls,scope=a['scope'],execution=dict(artifact_root=str(O/'actual_run'),real_authorization=ap,resume=False),registry=r)
 put('feature_rows.json',[asdict(x)for x in rows]);put('component_receipts.json',receipts)
 stats={}
 for sid in sorted(set(x.source_id for x in rows)):
  selected=[x for x in rows if x.source_id==sid];stats[sid]=dict(rows=len(selected),states=dict(Counter(x.value_status for x in selected)))
 put('result.json',dict(status='EXECUTED_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),exit_code=0,elapsed_seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,total_rows=len(rows),sources=stats,payload_bytes=sum(x['payload_file_bytes']for x in receipts),files=sum(len(x['reads'])for x in receipts),effects=0))
 print(json.dumps(dict(status='EXECUTED_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),rows=len(rows),sources=stats),ensure_ascii=False))
except BaseException as e:
 put('failure_receipt.json',dict(status='FAILED_PRESERVE_NO_AUTOMATIC_RETRY',PID=os.getpid(),elapsed_seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,error=repr(e),traceback=traceback.format_exc()));raise
