"""Sparse qualification candidates bound to unchanged full original rasters."""
import gzip,json,hashlib
from collections import Counter
import numpy as np
from adapter import H,G,B,Q,NATIVE,doc,pin,checked,save,setup,evaluate

def verify_commit(actual,declared):
 assert set(declared)in[{'bytes','sha256'},{'path','bytes','sha256'}], 'ORIGINAL_COMMIT_SCHEMA_CHANGED'
 assert all(actual[k]==v for k,v in declared.items()),'ORIGINAL_COMMIT_BYTES_HASH_OR_PATH_DRIFT'

def metadata():
 ready=doc(Q/'READY.json');monthly={k:v['node']for k,v in ready['nodes'].items()};years=[];allnodes=dict(monthly)
 for y in range(2010,2026):
  scope=doc(G/'technical_full_history_scope_v1'/f'{y}.json');idx=doc(checked(scope['qualification_index']));checked(scope['qualification_array'])
  for a in idx['appointments']:
   n=a['qualification_node'];assert n['key']not in allnodes or allnodes[n['key']]==n;allnodes[n['key']]=n
  assert not any(r['native']==NATIVE for r in scope['jobs']);years.append((y,scope,idx))
 assert len(monthly)==456 and Counter(k.split(':')[0]for k in monthly)=={'DELAYED':192,'HISTORY':264}
 return ready,monthly,years,list(allnodes.values())

def invariant(old,new,col):
 assert old.keys()==new.keys();out={}
 for k in old:
  a,b=old[k],new[k];assert a.shape==b.shape and a.dtype==b.dtype
  if k in ['state','reason']:
   assert np.array_equal(a[:,:col],b[:,:col])and np.array_equal(a[:,col+1:],b[:,col+1:]),('OTHER_NATIVE_DRIFT',k)
   view=np.concatenate([a[:,:col],a[:,col+1:]],axis=1);out[k]=hashlib.sha256(view.tobytes()).hexdigest()
  else:assert np.array_equal(a,b),('OTHER_SOURCE_LANE_DRIFT',k);out[k]=hashlib.sha256(a.tobytes()).hexdigest()
 return out

def run():
 ready,monthly,years,nodes=metadata();ctx=setup(nodes);save(H/'ASSEMBLY.json',dict(evidence=ctx['evidence'],original_predicate_sha=ctx['original_predicate_sha'],adapted_predicate_sha=hashlib.sha256(ctx['adapted_predicate'].encode()).hexdigest(),clock_ast_sha=hashlib.sha256(ctx['clock_ast'].encode()).hexdigest(),predicate_change='SINGLE_ADR_GUARD_CONJUNCTION_PLUS_NATIVE_DATE_BOUND_TYPE_HELPER',master_rewritten=False))
 # Actual complete original engine/provider probes verify the sparse method at
 # both terminal dates; all 21051 other rows and source columns remain exact.
 probes=[]
 for key in ['DELAYED:201001','DELAYED:202512','HISTORY:200401']:
  node=monthly[key];frames=[p.query_state(node['date_key'])for p in ctx['providers']];a,b=frames;keep=a.permaticker!=NATIVE;assert a.loc[keep].equals(b.loc[keep]);changed=[c for c in a if not a[c].equals(b[c])];assert set(changed)<=set(['eligible','eligibility_unknown','eligibility_reason','paired_subset_eligible'])
  calls=[p.for_node(node,frame=f)for p,f in zip(ctx['providers'],frames)];assert all(len(x['candidates'])==21052 and x['roster_consumable']for x in calls)
  probes.append(dict(node=key,full_namespace=21052,other_natives_exact=21051,changed_columns=changed,original_provider_clock_reason=[x['reason']for x in calls]));del frames,calls,a,b
 with np.load(Q/'axis.npz',allow_pickle=False)as ax:col=np.flatnonzero(ax['native']==NATIVE);assert len(col)==1;col=int(col[0])
 patches=[];invariants=[];counts=Counter();monthly_results={}
 with gzip.open(H/'NODE_DIFFERENCES.jsonl.gz','xt',encoding='utf-8')as output:
  for part in sorted({v['part']for v in ready['nodes'].values()}):
   ref=pin(Q/part/'raster.npz');commit=doc(Q/part/'COMMIT.json');verify_commit(ref,commit['raster']);enum=commit['reason_codes']
   with np.load(checked(ref),allow_pickle=False)as a:old={k:a[k].copy()for k in a.files}
   new={k:v.copy()for k,v in old.items()}
   for key,v in ready['nodes'].items():
    if v['part']!=part:continue
    i=v['index'];assert str(old['keys'][i])==key;result=evaluate(ctx,v['node']);assert result['old_state']==int(old['state'][i,col]);assert int(old['reason'][i,col])==enum[result['old']['eligibility_reason']]
    assert result['roster_consumable'];new['state'][i,col]=result['new_state'];new['reason'][i,col]=enum[result['new']['eligibility_reason']];counts[(key.split(':')[0],result['old_state'],result['new_state'])]+=1
    result.update(source_raster=ref,source_index=i,source_axis=pin(Q/'axis.npz'),source_native_column=col);output.write(json.dumps(result,ensure_ascii=False,allow_nan=False)+'\n');monthly_results[key]=result
    patches.append(dict(key=key,source=ref,row=i,native_column=col,old_state=result['old_state'],new_state=result['new_state'],new_reason=result['new']['eligibility_reason']))
   invariants.append(dict(part=part,source=ref,unchanged_lanes_and_other_columns=invariant(old,new,col)));del old,new
 daily_counts=[]
 with gzip.open(H/'DAILY_DIFFERENCES.jsonl.gz','xt',encoding='utf-8')as output:
  for year,scope,index in years:
   ref=scope['qualification_array']
   with np.load(checked(ref),allow_pickle=False)as a:old={k:a[k].copy()for k in a.files}
   cols=np.flatnonzero(old['native']==NATIVE);assert len(cols)==1;c=int(cols[0]);new={k:v.copy()for k,v in old.items()};year_count=Counter()
   for i,appointment in enumerate(index['appointments']):
    node=appointment['qualification_node'];result=evaluate(ctx,node);enum=index['reason_codes_by_decision_date'][node['date_key']];assert int(old['state'][i,c])==result['old_state']and int(old['reason'][i,c])==enum[result['old']['eligibility_reason']];assert result['roster_consumable']
    new['state'][i,c]=result['new_state'];new['reason'][i,c]=enum[result['new']['eligibility_reason']];year_count[(result['old_state'],result['new_state'])]+=1
    result.update(observation=appointment['observation_session'],source_raster=ref,source_index=i,source_native_column=c,source_index_pin=scope['qualification_index']);output.write(json.dumps(result,ensure_ascii=False,allow_nan=False)+'\n')
   invariants.append(dict(year=year,source=ref,unchanged_lanes_and_other_columns=invariant(old,new,c)));daily_counts.append(dict(year=year,positions=len(index['appointments']),changes={str(k):v for k,v in year_count.items()}));del old,new
 assert counts=={('DELAYED',2,1):192,('HISTORY',2,1):264}
 assert sum(x['positions']for x in daily_counts)==4024
 save(H/'DIFFERENCE_READY.json',dict(status='SPARSE_QUALIFICATION_CANDIDATE_NOT_DEPLOYED',evidence=ctx['evidence'],nodes=pin(H/'NODE_DIFFERENCES.jsonl.gz'),daily=pin(H/'DAILY_DIFFERENCES.jsonl.gz'),node_counts={str(k):v for k,v in counts.items()},daily_years=daily_counts,full_namespace_probes=probes,invariants=invariants,patches=patches,old_nonaffected_full_columns_exact=True,new_master_written=False,current_pointers_switched=False,factor_calls=0,formal_credit=0))
 print('PASS192 delayed264 history4024 daily; original other conditions and full namespace probes retained')
if __name__=='__main__':run()
