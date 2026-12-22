"""Exact existing producer and streaming checker with only per-job paths/budget bound."""
from pathlib import Path
from types import FunctionType
import sys,json,hashlib
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PIPE=BASE.parent/'本地自动流水线_2026-12-03';STREAM=BASE/'cross26_check_stream_v3'
def pin(p):
 h=hashlib.sha256();size=0
 with p.open('rb') as f:
  for raw in iter(lambda:f.read(2<<20),b''):h.update(raw);size+=len(raw)
 return dict(path=str(p),bytes=size,sha256=h.hexdigest())
def checked(ref):
 p=Path(ref['path']);assert pin(p)==ref,'EXACT_EXECUTION_PIN_DRIFT';return p

def basis(bucket,lane):
 for ref in json.loads((HERE/'CODE_RELEASE.json').read_text())['pins']:checked(ref)
 assert lane.is_relative_to(HERE) and lane.name.startswith('lane_')
 for ref in json.loads((lane/'RELEASE.json').read_text())['pins']:checked(ref)
 owned=json.loads((lane/'QUEUE.json').read_text())['jobs'];assert bucket in [j['bucket'] for j in owned]
 job=next(j for j in json.loads((HERE/'INPUT_ACCEPTANCE.json').read_text())['records'] if j['bucket']==bucket)
 r=json.loads(checked(job['request']).read_text());gold=json.loads(checked(job['gold']).read_text());w=json.loads(checked(job['independent_witness']).read_text());assert r['scope']['bucket']==bucket and r['scope']['year']=='2010' and r['endpoint_block']==8 and gold['request']==job['request'] and gold['scope']==r['scope'] and w['samples']==312 and w['reference_unknowns_preserved']
 for ref in job['native_exits'].values():
  e=json.loads(checked(ref).read_text());assert e['native_exit']==0 and e['reason'] is None and e['source']=='OWN_SUBPROCESS_WAIT'
 out=lane/'outputs'/f'bucket_{bucket:02d}';out.parent.mkdir(exist_ok=True)
 return job,r,out

def compute(bucket,lane):
 job,r,out=basis(bucket,lane);sys.path.insert(0,str(PIPE/'other39_cross26'));import run as producer
 old=producer.CAPS;caps=old|dict(output_bytes=256<<20);assert {k for k in caps if caps[k]!=old[k]}=={'output_bytes'} and caps['rss_bytes']==1<<30 and caps['threads']==2
 function=FunctionType(producer.compute.__code__,producer.compute.__globals__|dict(CAPS=caps));assert function.__code__ is producer.compute.__code__
 return function(r,job['request'],Path(job['shared_market']),out)

def check(bucket,lane,task):
 job,r,out=basis(bucket,lane);exit_path=lane/'native'/task/'compute.exit.json';e=json.loads(exit_path.read_text());ready=json.loads((out/'RESULT_READY.json').read_text());assert e['native_exit']==0 and e['reason'] is None and e['source']=='OWN_SUBPROCESS_WAIT' and e['pid']==ready['native_pid'] and ready['request']==job['request'] and ready['keys']==job['keys']
 sys.path.insert(0,str(PIPE/'other39_cross26'));import check as original
 sys.path.insert(0,str(STREAM));from check_entry import source_function;from stream_trace import stream_trace
 source=source_function((PIPE/'other39_cross26/check.py').read_text());namespace=vars(original)|dict(STREAM_TRACE=lambda ref,cap:stream_trace(ref,cap,original.read));exec(compile(source,'original_cross26_compare:per_scope_stream_only','exec'),namespace)
 result=namespace['compare'](job['request'],job['gold'],out,out/'CHECK_RECEIPT.json')
 method=dict(status='EXACT_ORIGINAL_PRODUCER_AND_STREAM_FULL_COMPARE_RETURNED',bucket=bucket,scope=r['scope'],keys=ready['keys'],states=ready['states'],samples=312,finite_arithmetic_cases=0,request=job['request'],gold=job['gold'],compute_exit=pin(exit_path),production_ready=pin(out/'RESULT_READY.json'),checker_receipt=result,original_checker=pin(PIPE/'other39_cross26/check.py'),stream_reader=pin(STREAM/'stream_trace.py'),budget=dict(output_bytes=256<<20,rss_bytes=1<<30,threads=2,endpoint_block=8),old_128MiB_not_claimed_passed=True,all_keys_independent_arithmetic=False,full_history_complete=False,formal_posted=False,efficacy_authorized=False,effects=False)
 with (out/'CHECK_METHOD.json').open('x') as f:json.dump(method,f,ensure_ascii=False,indent=2)
 return method
