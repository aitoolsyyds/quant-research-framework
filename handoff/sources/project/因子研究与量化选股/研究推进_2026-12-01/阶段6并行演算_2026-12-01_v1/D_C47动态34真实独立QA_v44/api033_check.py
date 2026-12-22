"""Actual effective REAL native API call, independently checked by Fraction ranks."""
from pathlib import Path
from fractions import Fraction as F
from bisect import bisect_left,bisect_right
import sys,io,json,hashlib,math,resource,os
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;C=H.parent/'C_REAL动态截面34接入_v47';PROJECT=H.parents[3];sys.path.insert(0,str(C));opens={};baseline=json.loads((H/'result.json').read_text())['read_bytes'];members={r['path']:r for r in json.loads((C/'delivery_manifest.json').read_text())['files']};reads=[]
allowed={str(C/'daily_run1/prepared_axes.json'),str(C/'daily_run1/prepared_inputs.npz')}
def audit(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(os.fsdecode(args[0])).resolve()
 if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT):
  if not p.is_relative_to(H):raise RuntimeError('QA_WRITES_ONLY_OWN_DIRECTORY')
  return
 if not p.is_relative_to(PROJECT):return
 if p.suffix in ['.parquet','.npz','.gz','.csv']and str(p)not in allowed:raise RuntimeError('NO_ADDITIONAL_REAL_INPUT:'+str(p))
 if p.suffix in ['.py','.json']and p.is_file():opens[str(p)]=opens.get(str(p),0)+1
sys.addaudithook(audit)
import numpy as np,pyarrow as pa
pa.set_cpu_count(2);pa.set_io_thread_count(2)
from native033_overlay import NativeRuntime
from runtime import RealContext

def read(p):
 b=p.read_bytes();pin=members[str(p)];assert len(b)==pin['bytes']and hashlib.sha256(b).hexdigest()==pin['sha256'];reads.append(dict(path=str(p),bytes=len(b),sha256=pin['sha256']));return b
axes=json.loads(read(C/'daily_run1/prepared_axes.json'));a=dict(np.load(io.BytesIO(read(C/'daily_run1/prepared_inputs.npz')),allow_pickle=False));ids=axes['native_axis'];ix={p:i for i,p in enumerate(ids)};schedule=next(iter(axes['schedule'].values()));ctx=RealContext(ids,axes['calendar'],axes['pools'],schedule,'daily',snapshots=['INDEPENDENT_QA_EXISTING_C47_PREPARATION'],input_refs=[{'prepared_manifest':str(C/'delivery_manifest.json')}]);masks=dict(open=897,close=776)
def leaf(p,t,f):
 i=ix[p];o=int(a['ordinals'][i,t]);v=float(a[f][i,t]);state='VALID'if o>=0 and math.isfinite(v)and v>0 and not a['bad_clock'][i,t]and a['common_unit_ready'][i,t]==1 and not int(a['field_issue_mask'][i,t])&masks[f]else'KNOWN_DOMAIN_INVALID'
 return v if state=='VALID'else None,state,axes['calendar'][t]['input_ready_at'],(o,f)
ctx.leaf_provider=leaf;rt=NativeRuntime();seen=[];original=rt.c.CORE33.calculate
def spy(rows,keys):
 seen.append([r['security_id']for r in rows]);return original(rows,keys)
rt.c.CORE33.calculate=spy
z=rt.calculate('FORMULAIC101:033',ctx);rt.c.CORE33.calculate=original
pool=axes['pools'][-1]['members'];assert seen==[pool] # Native keys, no temporary reidentification.
values={p:F.from_float(float(a['open'][ix[p],252]))/F.from_float(float(a['close'][ix[p],252]))for p in pool};ordered=sorted(values.values());N=len(ordered)
for r in z['rows']:
 v=values[r['security_id']];expected=F(bisect_left(ordered,v)+bisect_right(ordered,v)+1,2*N);assert r['exact_fraction']==str(expected)and r['raw']==float(expected)and r['status']=='VALID'and r['execution_version']=='C47_REAL_NATIVE033_KEY_BOUNDARY_V1_1'
metadata_upper=sum(Path(p).stat().st_size*n for p,n in opens.items());prepared_new=sum(r['bytes']for r in reads);assert baseline['prepared']+prepared_new<=67108864 and baseline['current_and_metadata']+metadata_upper<=67108864
r=dict(status='PASS_ACTUAL_EFFECTIVE_NATIVE033_REAL_API',PID=os.getpid(),rows=len(z['rows']),independent_Fraction_matches=len(z['rows']),native_keys_unchanged=True,temporary_keys_seen=False,prepared_new_bytes=prepared_new,prepared_cumulative=baseline['prepared']+prepared_new,public_code_metadata_open_size_upper_bound=metadata_upper,public_code_metadata_opens=opens,current_plus_public_metadata_upper=baseline['current_and_metadata']+metadata_upper,actual_input_reads=reads,original_source_reads=0,RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,threads=pa.cpu_count(),no_IC=True)
(H/'actual_api033_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print('REAL_NATIVE033_API_PASS',r['rows'],r['RSS'],metadata_upper,flush=True)
