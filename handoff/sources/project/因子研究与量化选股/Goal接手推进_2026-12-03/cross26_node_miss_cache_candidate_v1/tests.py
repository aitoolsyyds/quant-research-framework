"""Artificial side-effect tests using exact frozen C47 ranked_compact. No real arrays/formulas."""
from pathlib import Path
from types import SimpleNamespace,MethodType
from datetime import datetime,timezone
from fractions import Fraction
import ast,importlib.util,json,tempfile
import cache
HERE=Path(__file__).resolve().parent;G=HERE.parent;BASE=G.parent
SOURCE=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_REAL动态截面34接入_v47/runtime.py'
def module():
 s=importlib.util.spec_from_file_location('_fixture_actual_c47',SOURCE);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
M=module();NOW=datetime(2011,1,3,21,tzinfo=timezone.utc)
def make():
 ctx=SimpleNamespace(ids=['A','B','C'],cal=[dict(period_id='2011-01-03',input_ready_at=NOW.isoformat())],signal=NOW,ref_limit=None,refs={},unknown=[],known_nulls=set(),max_clock=None,trace_nodes={},current_source_id='FORMULAIC101:037',freq='daily',schedule=dict(period_id='2011-01-03',asof_index=0,output_ids=['A'],signal_available_at=NOW.isoformat()),clock=lambda x:datetime.fromisoformat(x))
 ctx.dto=dict(pools=[dict(members=ctx.ids,expected_members=ctx.ids,known_at=NOW.isoformat(),source_binding={'pin':'fixture'})])
 def pool(t):ctx.unknown.append('POOL_UNKNOWN');return ctx.ids
 ctx.pool=pool;ctx.runtime=SimpleNamespace(c=SimpleNamespace(BASE=SimpleNamespace(rank=lambda v,p:v)))
 op=SimpleNamespace(ctx=ctx,ranks={},traces={},node_stats=[],sums={},prices={});op.ranked=MethodType(M.ranked_compact,op);return op

def contract(op,source):
 return dict(schema='C47_037_FULL_MISS_TRANSACTION_V1',source_id='FORMULAIC101:037',source_pins=[cache.pin(SOURCE)],input_pins=[cache.pin(source)],carrier_shape=[3,1,5],carrier_native_columns=[0,1,2],context_ids=op.ctx.ids,namespace_candidates=21052,full_reference_pool_confirmed=False,source_version='fixture',project_version='fixture',parameters={},variant_key='fixture',window_rule='ARTIFICIAL_NOT_FULL_NAMESPACE_OR_REAL037',calendar_order=['2011-01-03'],tie_order=op.ctx.ids,scope_policy='ARTIFICIAL_THREE_MEMBERS_ONLY')
def exercise(op,nested=True):
 def leaf(p):
  ctx=op.ctx;ctx.refs['LEAF',p,0,'open']=1;ctx.known_nulls.add('SOURCE_NULL');ctx.unknown.extend(['LEAF_UNKNOWN','LEAF_UNKNOWN']);op.prices[p]=Fraction(1,3)
  if nested:op.ranked('fixture_child',0,lambda q:Fraction(2,7))
  return Fraction(1,3)
 a=op.ranked(cache.LABELS[0],0,leaf);assert a is op.ranks[cache.LABELS[0],0]
 b=op.ranked(cache.LABELS[1],0,lambda p:Fraction(3,7));assert b is op.ranks[cache.LABELS[1],0]
 return cache.snapshot(op)
def must_fail(fn):
 try:fn()
 except (ValueError,AssertionError):return
 raise AssertionError('NEGATIVE_DID_NOT_REJECT')
def main():
 cases=[]
 with tempfile.TemporaryDirectory()as tmp:
  d=Path(tmp);source=d/'fake_input';source.write_text('ARTIFICIAL');root=d/'cache';a=make();events=[];c=contract(a,source);a.ranked=cache.bind(a,a.ranked,root,c,events);first=exercise(a);assert [x['kind']for x in events]==['ORIGINAL_FULL_MISS_PERSISTED']*2;cases.append('original_miss_nested_child_full_snapshot')
  b=make();b.ctx.schedule['output_ids']=['B'];aliases={k:getattr(b,k)for k in cache.OP_FIELDS};ctxaliases={k:getattr(b.ctx,k)for k in['refs','unknown','known_nulls','trace_nodes']};hits=[]
  def forbidden(*args):raise AssertionError('MATH_CALLED_ON_COLD_REPLAY')
  other=d/'other_bucket_input';other.write_bytes(source.read_bytes());b.ranked=cache.bind(b,forbidden,root,c|dict(input_pins=[cache.pin(other)]),hits);second=exercise(b);assert second==first and [x['kind']for x in hits]==['COLD_FULL_MISS_REPLAY']*2
  assert all(getattr(b,k)is v for k,v in aliases.items())and all(getattr(b.ctx,k)is v for k,v in ctxaliases.items());assert 'SOURCE_NULL'in b.ctx.known_nulls and b.ctx.unknown.count('LEAF_UNKNOWN')==6 and ('fixture_child',0)in b.ranks and len(b.node_stats)==3;cases.extend(['cold_process_miss_semantics_not_original_hit','known_null_duplicate_unknown_stats_child_caches','top_level_aliases_preserved','output_native_independence_fixture','same_content_different_bucket_input_path_hit'])
  x=make();x.ctx.signal=NOW.replace(hour=22);x.ranked=cache.bind(x,forbidden,root,c,[]);must_fail(lambda:exercise(x));cases.append('signal_drift_no_hit')
  x=make();x.ctx.known_nulls.add('PRIOR');x.ranked=cache.bind(x,forbidden,root,c,[]);must_fail(lambda:exercise(x));cases.append('prior_state_drift_no_hit')
  for key in ['source_version','tie_order','window_rule','carrier_shape']:
   changed=c|{key:'DRIFT'};x=make();x.ranked=cache.bind(x,forbidden,root,changed,[]);must_fail(lambda:exercise(x));cases.append(key+'_drift_no_hit')
  x=make();x.ranked=cache.bind(x,forbidden,root,c,[]);must_fail(lambda:x.ranked(cache.LABELS[0],0,lambda p:1,lambda v:v));cases.append('custom_ranker_rejected')
  file=Path(events[0]['cache']['path']);raw=file.read_bytes();doc=json.loads(raw);doc['after_sha256']='0'*64;file.write_bytes(cache.blob(doc));x=make();x.ranked=cache.bind(x,forbidden,root,c,[]);must_fail(lambda:exercise(x));file.write_bytes(raw);cases.append('body_hash_corruption_rejected')
  x=make();x.ctx.dto['pools'][0]['unknown_count']=999;x.ranked=cache.bind(x,forbidden,root,c,[]);must_fail(lambda:exercise(x));cases.append('actual_pool_metadata_drift_no_hit')
  finite=make();finite.ctx.pool=lambda t:finite.ctx.ids;finite_events=[];finite.ranked=cache.bind(finite,finite.ranked,d/'finite',c,finite_events);finite_values=finite.ranked(cache.LABELS[0],0,lambda p:Fraction(3,11));assert all(type(v)is Fraction for v in finite_values.values())
  cold=make();cold.ctx.pool=lambda t:cold.ctx.ids;cold.ranked=cache.bind(cold,forbidden,d/'finite',c,[]);assert cold.ranked(cache.LABELS[0],0,forbidden)==finite_values and cache.snapshot(cold)==cache.snapshot(finite);cases.append('finite_exact_fraction_rank_map_roundtrip')
  failed=make();failed_root=d/'failed';failed.ranked=cache.bind(failed,failed.ranked,failed_root,c,[])
  def fail(p):raise ValueError('PRESERVED_ORIGINAL_EXCEPTION')
  must_fail(lambda:failed.ranked(cache.LABELS[0],0,fail));assert not list(failed_root.glob('*.json'));cases.append('original_exception_no_cache_published')
  source.write_text('DRIFT');must_fail(lambda:cache.bind(make(),forbidden,root,c,[]));cases.append('input_pin_drift_rejected')
  must_fail(lambda:cache.pack(0.5));must_fail(lambda:cache.validate_transition(cache.pack(dict(op={k:{} if k!='node_stats'else[]for k in cache.OP_FIELDS},ctx=dict(refs={'lost':1},unknown=[],known_nulls=set(),max_clock=None,ref_limit=None,trace_nodes={}))),cache.pack(dict(op={k:{} if k!='node_stats'else[]for k in cache.OP_FIELDS},ctx=dict(refs={},unknown=[],known_nulls=set(),max_clock=None,ref_limit=None,trace_nodes={})))));cases.extend(['float_state_rejected','nonmonotone_mutation_rejected'])
 print(json.dumps(dict(status='ARTIFICIAL_ONLY_EXACT_C47_MISS_STATE_TESTS_PASSED',cases=cases,count=len(cases),real_formula_calls=0,full21052_namespace_tested=False),ensure_ascii=False))
if __name__=='__main__':main()
