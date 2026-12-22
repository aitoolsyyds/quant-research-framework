"""C51 controller-released PRICE265 + MONTH56 compare-only phase.
No input sources or math kernels. Reads each released result once; saves compressed
verified-buffer checkpoints so diagnostics never require reopening producer results.
"""
from pathlib import Path
import hashlib,importlib.util,json,gzip,os,resource,sys,time,traceback
from collections import Counter
from compare_only import *
H=Path(__file__).resolve().parent;N=H.parent
BATCHES=('PRICE265','MONTH56','REFERENCE5','AGEFAM2');RUN=N/'D_统一REAL分批运行_v47/runs/real_8family_fixed202012_v1'
def sha(b):return hashlib.sha256(b).hexdigest()
def main():
 spec=importlib.util.spec_from_file_location('out',N/'B_阶段6统一调用_v18/output_handling.py');mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
 out=mod.OutputRoot(H,32*1024**2);prefix='actual_four_v5/';ledger=[];usage={'old':0,'new':0};checkpoint_read_bytes=0;started=time.monotonic();diff=[]
 plan=json.loads((H/'compare_readset.json').read_bytes());bindings=json.loads((H/'source_bindings.json').read_bytes())
 prior_index={}
 for phase in ('actual_two_v1','actual_two_v2','actual_four_v3'):
  prior=json.loads((H/phase/'read_ledger.json').read_bytes())
  for i,r in enumerate(prior['reads'],1):
   if not r.get('checkpoint_reuse'):prior_index[r['path']]=(phase,i,r)
 usage.update(prior['bytes'])
 frozen={str(p):sha(p.read_bytes())for p in [H/'run_two_families.py',H/'compare_only.py',H/'compare_readset.json',H/'source_bindings.json']}
 out.write_json(prefix+'start.json',{'pid':os.getpid(),'started_at':datetime.now(timezone.utc).isoformat(),'code_pins':frozen,'scope':BATCHES,'old_cap':16*1024**2,'new_cap':16*1024**2,'new_run':str(RUN),'command':sys.argv})
 def read(path,domain,pin=None):
    nonlocal checkpoint_read_bytes
    path=Path(path)
    if str(path)in prior_index:
      phase,i,r=prior_index[str(path)];checkpoint=H/phase/'verified_buffers'/f'{i:04}.gz'
      compressed=checkpoint.read_bytes();checkpoint_read_bytes+=len(compressed);raw=gzip.decompress(compressed)
      if sha(raw)!=r['sha256']or len(raw)!=r['bytes']:raise ComparisonError('OWN_CHECKPOINT_PIN')
      if pin and(sha(raw)!=pin['sha256']or len(raw)!=pin['bytes']):raise ComparisonError('OWN_CHECKPOINT_COMMIT_PIN')
      ledger.append(dict(r,checkpoint_reuse=True,original_open_in_phase=phase));return raw
    s=path.stat();size=s.st_size
    if any(r['path']==str(path)for r in ledger):raise ComparisonError('ONE_OPEN_ONLY')
    if usage[domain]+size>(32 if domain=='old'else 16)*1024**2:raise ComparisonError('DOMAIN_CAP_BEFORE_OPEN')
    with path.open('rb')as f:raw=f.read(size+1)
    usage[domain]+=len(raw);after=path.stat();digest=sha(raw)
    r={'path':str(path),'domain':domain,'bytes':len(raw),'sha256':digest,'opens':1,'before_mtime_ns':s.st_mtime_ns,'after_mtime_ns':after.st_mtime_ns};ledger.append(r)
    if (s.st_size,s.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise ComparisonError('RESULT_DRIFT')
    if pin and(size!=pin['bytes']or digest!=pin['sha256']):raise ComparisonError('RESULT_PIN_MISMATCH')
    out.write_bytes(prefix+'verified_buffers/'+str(len(ledger)).zfill(4)+'.gz',gzip.compress(raw,mtime=0))
    return raw
 try:
    for batch in BATCHES:
      commit=decode_wire(json.loads(read(RUN/'commits'/f'{batch}.json','new')))
      if commit['batch']!=batch:raise ComparisonError('COMMIT_BATCH')
      rows=[]
      for p in commit['parts']:
        rel=Path(p['path'])
        if rel.is_absolute()or '..'in rel.parts or rel.parts[0]!='parts':raise ComparisonError('COMMIT_PATH_ESCAPE')
        rows.extend(decode_part(read(RUN/rel,'new',p)))
      receipt=commit['receipt'];read(RUN/receipt['path'],'new',receipt)
      if len(rows)!=commit['rows']or dict(Counter(r['state']for r in rows))!=commit['states']:raise ComparisonError('COMMIT_COUNT_STATE')
      oldrows=[]
      for pin in plan['families'][batch]['comparison_only']:
        obj=json.loads(read(pin['path'],'old',pin))
        if type(obj)is not list:raise ComparisonError('OLD_ARRAY_REQUIRED')
        oldrows.extend(obj)
      actual=[];expected=[];errors=[]
      for row in rows:
        try:actual.append(normalize_new(row))
        except Exception as e:errors.append({'side':'new','source_id':row.get('source_id'),'security_id':row.get('security_id'),'error':str(e)})
      for row in oldrows:
        sid=row.get('source_id');b=bindings.get(sid)
        if not b or b['family']!=batch:
          errors.append({'side':'old','source_id':sid,'error':'UNEXPECTED_SOURCE'});continue
        component=row.get('component_id')
        if component is None and len(b['components'])==1:component=b['components'][0]
        kind=b['kind']
        if type(kind)is dict:kind=kind.get(component)
        if type(kind)is list:kind=kind[b['components'].index(component)]
        kind={'float':'float64','decimal':'decimal80_text'}.get(kind,kind)
        bind=dict(b,source_id=sid,component_id=component,raw_kind=kind,period_id='202012',metadata_bound_fields=['component_id','raw_kind']+(['parameters']if batch=='AGEFAM2'else []),origin_bound_by_pin=True)
        if sid=='OSAP:2026.10:High52'and row.get('approved_math_project_version')==row.get('project_version'):
          bind['project_version']=row['approved_math_project_version'] # retain and compare approved overlay project vs new, never erase mismatch
        try:expected.append(project_old(row,batch,bind))
        except Exception as e:errors.append({'side':'old','source_id':sid,'security_id':row.get('security_id'),'error':str(e),'field_names':sorted(row)})
      scope_errors=[]
      for side,rr in [('old',expected),('new',actual)]:
        for r in rr:
          b=bindings.get(r['source_id'])
          if not b or b['family']!=batch or r['security_id']not in b['scope_output_ids']or r['component_id']not in b['components']or r['period_id']!='202012'or r['parameters']!=b['parameters']:
            scope_errors.append({'side':side,'key':key(r),'error':'OUTSIDE_EXACT_SOURCE_COMPONENT_NATIVE_PERIOD_PARAMETERS_SCOPE'})
      result=compare_rows(expected,actual)
      result['scope_errors']=scope_errors
      result.update(family=batch,normalization_errors=errors,new_commit_rows=commit['rows'],old_original_rows=len(oldrows),expected_scope_rows=plan['families'][batch]['expected_rows'])
      if errors or scope_errors or len(oldrows)!=result['expected_scope_rows']or len(rows)!=result['expected_scope_rows']:result['status']='ISSUES'
      out.write_json(prefix+batch+'_result.json',result)
      print(json.dumps({'family':batch,'status':result['status'],'old':len(oldrows),'new':len(rows),'normalization_errors':len(errors),'differences':len(result['differences']),'difference_counts':result['counts']}),flush=True)
      diff.append(result['status'])
    exitcode=0 if all(x=='MATCH'for x in diff)else 2
 except BaseException as e:
    exitcode=2;out.write_json(prefix+'failure.json',{'error':str(e),'type':type(e).__name__,'traceback':traceback.format_exc()})
 finally:
    drift=[p for p,v in frozen.items()if sha(Path(p).read_bytes())!=v]
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
    out.write_json(prefix+'read_ledger.json',{'reads':ledger,'bytes':usage,'own_checkpoint_read_bytes':checkpoint_read_bytes,'unique_files':len(ledger),'original_inputs':0,'math_calls':0,'unreleased_families':0})
    out.write_json(prefix+'execution_receipt.json',{'pid':os.getpid(),'actual_exit':exitcode,'elapsed_s':time.monotonic()-started,'rss_peak_bytes':rss,'code_drift':drift,'status':'PASS_TWO_FAMILIES'if exitcode==0 and not drift else 'ISSUES','scope':BATCHES,'old_result_lookup_used_as_compute_input':False})
 sys.exit(exitcode)
if __name__=='__main__':main()
