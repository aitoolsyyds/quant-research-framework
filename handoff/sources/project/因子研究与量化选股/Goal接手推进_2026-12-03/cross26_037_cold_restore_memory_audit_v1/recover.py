"""Replay only a persisted transaction state through original validation/restore. No factor math."""
from pathlib import Path
from types import SimpleNamespace
import importlib.util,json,sys,os,resource,time,gc,copy
H=Path(__file__).resolve().parent;G=H.parent;FAILED=G/'cross26_037_memory_recovery_execution_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
T=load(G/'cross26_037_snapshot_publish_memory_v1/transaction.py','_original_math_exact_typed_functions');rss=load(G/'technical_27_2024_memory_candidate_v1/observe.py','_original_rss_units')
def note(stage,**extra):
 with(H/'STAGES.jsonl').open('a')as f:f.write(json.dumps(dict(stage=stage,pid=os.getpid(),rss=rss.current_rss(),highwater=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,**extra))+'\n');f.flush();os.fsync(f.fileno())
def main():
 plan=json.loads((H/'PLAN.json').read_bytes())
 for r in plan['pins']:T.checked(r)
 ref=plan['last_unfinished_readonly_cache'];note('BEFORE_CACHE_PARSE');d=json.loads(T.checked(ref).read_bytes());note('AFTER_CACHE_PARSE')
 before_raw=T.unpack(d['before']);ctx=SimpleNamespace(**before_raw['ctx']);op=SimpleNamespace(ctx=ctx,**before_raw['op']);del before_raw;note('AFTER_EXISTING_BEFORE_STATE_RECONSTRUCTION')
 before=T.snapshot(op);key=copy.deepcopy(d['key']);assert before==d['before'];note('AFTER_FRESH_PACKED_BEFORE_AND_KEY')
 T.validate_document(d,key,before,d['creator_contract']);note('AFTER_ORIGINAL_VALIDATE_DOCUMENT_TWO_FULL_UNPACKS')
 T.restore(op,d['after']);note('AFTER_ORIGINAL_RESTORE');actual=T.snapshot(op);assert actual==d['after'];note('AFTER_ORIGINAL_EXACT_MISS_REPLAY_SNAPSHOT')
 result=dict(status='ORIGINAL_VALIDATION_RESTORE_STATE_EXACT_NO_FACTOR',source=ref,key_equal=key==d['key'],before_equal=before==d['before'],whole_after_equal=True,field_serialized_bytes={name:len(T.blob(d[name]))for name in ['key','before','after','creator_contract']},live_state_field_sizes={domain:{k:len(getattr(target,k))if isinstance(getattr(target,k),(list,dict,set,tuple))else None for k in names}for domain,target,names in [('op',op,T.OP_FIELDS),('ctx',ctx,T.CTX_FIELDS)]},no_actual_runtime_market_or_pool_loaded=True,real_factor_calls=0,production_memory_solved=False)
 with(H/'RESULT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
 assert T.pin(ref['path'])==ref
if __name__=='__main__':main()
