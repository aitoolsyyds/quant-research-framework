"""Original cross26 compare, replacing only whole-trace JSON decode in memory."""
from pathlib import Path
from hashlib import sha256
import ast,json,sys
from stream_trace import stream_trace
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03'
OLD=GOAL/'cross26_first_production_v1';PRODUCED=GOAL/'cross26_resume_v2'

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
def need(ok,reason):
 if not ok:raise ValueError(reason)
def checked(ref):
 p=Path(ref['path']);need(pin(p)==ref,'PIN_DRIFT:'+str(p));return p

def source_function(raw):
 node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='compare']
 original=ast.get_source_segment(raw,node)
 old='        traces=json.loads(gzip.decompress(read(trace,CAPS["output_bytes"])))'
 new='        traces=STREAM_TRACE(trace,CAPS["output_bytes"])'
 need(original.count(old)==1,'EXACT_ONE_ORIGINAL_TRACE_DECODE')
 source=original.replace(old,new)
 need(source.replace(new,old)==original,'ALL_OTHER_ASSERTIONS_AND_COMPARISON_CODE_UNCHANGED')
 compile(source,'original_cross26_check:stream_decode_only','exec')
 return source

def context():
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in release['pins']:checked(ref)
 refs=release['inputs'];exit=json.loads(checked(refs['compute_exit']).read_bytes());ready=json.loads(checked(refs['result_ready']).read_bytes())
 need(exit['native_exit']==0 and exit['reason'] is None and exit['source']=='OWN_SUBPROCESS_WAIT' and exit['pid']==ready['native_pid'],'ACTUAL_SUCCESSFUL_COMPUTE_EXIT_AND_PID')
 need(ready['request']==refs['request'] and ready['sources']==26 and ready['effects'] is False,'EXACT_ORIGINAL_PRODUCTION_SCOPE')
 for ref in refs.values():checked(ref)
 return release,refs,ready

def preflight():
 release,refs,ready=context();source=source_function(checked(refs['checker']).read_text())
 return dict(status='STREAM_CHECK_SOURCE_AND_SUCCESSFUL_PRODUCTION_PINS_PREFLIGHT_ONLY',keys=ready['keys'],members=len(ready['files']),source_sha256=sha256(source.encode()).hexdigest(),patch_sites=1,real_checker_run=False,rss_cap=2**30,old_failed_check_retained=refs['old_failed_check'],effects=False)

def check():
 release,refs,ready=context();sys.path.insert(0,str(PIPE/'other39_cross26'));import check as original
 source=source_function(checked(refs['checker']).read_text())
 namespace=vars(original)|dict(STREAM_TRACE=lambda ref,cap:stream_trace(ref,cap,original.read))
 exec(compile(source,str(PIPE/'other39_cross26/check.py')+':stream_memory_projection_only','exec'),namespace)
 result=namespace['compare'](refs['request'],refs['gold'],PRODUCED/'output',HERE/'CHECK_RECEIPT.json')
 metadata=dict(status='STREAM_TRACE_MEMORY_PROJECTION_ORIGINAL_COMPARE_RETURNED',comparison=result,original_checker=refs['checker'],stream_reader=pin(HERE/'stream_trace.py'),production_result=refs['result_ready'],original_trace_pins=[r for r in ready['files'] if Path(r['path']).name.startswith('ranks')],old_failed_check=refs['old_failed_check'],scope='Full original assertions and original samples; only node direct leaf ranges projected to exact field extrema in memory after complete compressed-pin verification',effects=False)
 with (HERE/'CHECK_METHOD.json').open('xb') as f:f.write(json.dumps(metadata,ensure_ascii=False,sort_keys=True).encode()+b'\n')
 return result
if __name__=='__main__':
 need(sys.argv[1:]==['preflight'],'CLI_PREFLIGHT_ONLY_PARENT_MUST_SUPERVISE_REAL_CHECK')
 print(json.dumps(preflight()))
