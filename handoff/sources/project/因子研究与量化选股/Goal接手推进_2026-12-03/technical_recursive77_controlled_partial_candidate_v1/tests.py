from pathlib import Path
from contextlib import contextmanager
from types import SimpleNamespace
import importlib.util,json
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_controlled_partial_only',H/'control.py');C=importlib.util.module_from_spec(s);s.loader.exec_module(C);p=C.doc(H/'PLAN.json')
# Fixtures contain metadata placeholders, no numeric engine or quote values.
charges=[];saved=[];unwind=[];observations=[];bound=C.Boundary('FIXTURE_DATE',lambda *x:None,lambda *x:observations.append(x),'FIXTURE_FULL77_SCOPE')
@contextmanager
def pool():
 try:yield
 finally:unwind.append('ORIGINAL_WITH_CONTEXT_EXIT')
def original77_fixture():
 with pool():
  for sid in p['full_sources']:
   rows=[dict(candidate_scope_sha256='FIXTURE_FULL77_SCOPE')for _ in range(p['component_counts'][sid])];bound.save_source(sid,'FIXTURE_DATE',rows);bound.observe('source_released',sid,'FIXTURE_DATE',0)
r=C.invoke(original77_fixture,bound,lambda x:saved.append(x),lambda c:charges.append(c));assert r['keys']==94 and r['complete']is False and unwind and charges[0]['outcome']=='CONTROLLED_PARTIAL' and len(saved)==1 and len(observations)==69
assert C.classify_native(dict(native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=10),r).startswith('PARTIAL_SOURCE_ONLY')
# An unrelated source error cannot turn into a successful partial; finally always charges.
def failed():raise RuntimeError('fixture_operator_failure')
try:C.invoke(failed,bound,lambda x:(_ for _ in()).throw(AssertionError('MUST_NOT_SAVE')),lambda c:charges.append(c))
except RuntimeError:pass
else:raise AssertionError('SOURCE_ERROR_SWALLOWED')
assert charges[-1]['outcome']=='ERROR'
rejected=0
def bad(fn):
 global rejected
 try:fn()
 except (AssertionError,ValueError):rejected+=1
 else:raise AssertionError('NEGATIVE_ACCEPTED')
bad(lambda:C.classify_native(dict(native_exit=-15,source='OWN_SUBPROCESS_WAIT',reason='RESOURCE_OR_TIME_LIMIT',peak_sampled_rss=10),r))
bad(lambda:C.classify_native(dict(native_exit=True,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=10),r))
bad(lambda:C.classify_native(dict(native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=(1<<30)+1),r))
bad(lambda:C.Boundary('FIXTURE',lambda*x:None,lambda*x:None,'s').observe('source_released',p['full_sources'][0],'FIXTURE',0))
# Build both unchanged original C131/source-reuse code paths without calling math.
source=next(Path(x['path'])for x in C.doc(C.G/'technical_recursive77_recovery_queue_v3/SCOPE_INDEX.json')['scopes'][0:0])if False else C.G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术77原生起点出处绑定修复_v131/adapter.py'
original=C.load(source,'_controlled_original_C131_no_evaluation');fn=C.bind_first69(original.run,bound);assert fn._source_sink_proof['inverse_ast_exact']
i=C.doc(C.G/'technical_recursive77_recovery_queue_v3/CANONICAL_INSPECTION.json');last=C.bind_remaining8(original.run,lambda*x:None,lambda*x:None,i);assert last._source_sink_proof['full77_guard_unchanged']
# Real previous wrong owner and debit, read-only original metadata.
B=C.load(C.Q/'api.py','_fixture_exact_original_q');full,_=B.scope(C.Q/'scopes/block_240',False);base=C.original_remaining(C.Q/'scopes/block_240',full,'storage',B);assert base['already_used_seconds']+1e-6>=209.168957083137
bad(lambda:C.original_remaining(C.Q/'scopes/block_240',full,'storage',SimpleNamespace(H=H)))
bad(lambda:C.add_charges(base,[dict(original_block='wrong',lane='storage',id='x',seconds=1)]))
assert C.add_charges(base,[dict(original_block='block_240',lane='storage',id='fixture',seconds=2)])['remaining_seconds']==base['remaining_seconds']-2
print(json.dumps(dict(status='NO_FORMULA_CONTROLLED69_PARTIAL_FINALLY_AND_REAL_PRIOR_TIME_OWNER_FIXTURES0',partial_sources=69,partial_keys=94,remaining_sources=8,remaining_keys=13,full77_code_bound_not_executed=True,finally_on_partial_and_error=True,negative_cases=rejected,real_original_storage_prior=base['already_used_seconds'],formula_calls=0)))
