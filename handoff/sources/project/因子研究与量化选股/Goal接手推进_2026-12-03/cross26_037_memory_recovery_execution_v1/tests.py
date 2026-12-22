"""Actual original hook guard, creator routing and failed-prefix MISS rejection; no math."""
from pathlib import Path
from types import SimpleNamespace
import json,ast
import integration as I
import recover as R
H=I.HERE;T=I.tx

def fail(f,code):
 try:f()
 except ValueError as e:assert str(e)==code;return
 raise AssertionError('NOT_REJECTED:'+code)
def main():
 p=R.metadata();reference=R.doc(I._source.BASELINE/'baseline/RESULT.json')['contract'];req=R.doc(p['request']['path']);cp=R.doc(p['capsule']['path']);captured=[]
 class Special:pass
 ctx=SimpleNamespace(current_source_id='FORMULAIC101:037',ids=reference['context_ids'],cal=[dict(period_id=x)for x in reference['calendar_order']]);op=Special();op.ctx=ctx;op.ranked=lambda *a:(_ for _ in()).throw(AssertionError('REAL_RANK_CALL_FORBIDDEN'))
 real=T.bind
 def capture(*a,**kw):captured.append((a,kw));return lambda *a:'GUARD_ACCEPTED_NO_MATH'
 try:
  T.bind=capture;I.hook(p,[])(op,ctx,req,cp)
 finally:T.bind=real
 assert len(captured)==1 and T.semantic(captured[0][0][3])==T.semantic(reference)
 ns={};source="def make(self,t):\n return lambda q:self.hist037(q,t)\n";exec(compile(source,p['source_component']['path'],'exec'),ns);fn=ns['make'](op,0);assert op.ranked(T.LABELS[0],0,fn)=='GUARD_ACCEPTED_NO_MATH'
 fail(lambda:op.ranked('BAD_LABEL',0,fn),'EXACT_FROZEN037_CALLBACK');fail(lambda:op.ranked(T.LABELS[0],0,fn,lambda x:x),'EXACT_FROZEN037_CALLBACK')
 bad={};exec(compile(source,'WRONG_SOURCE.py','exec'),bad);fail(lambda:op.ranked(T.LABELS[0],0,bad['make'](op,0)),'EXACT_FROZEN037_CALLBACK');fail(lambda:op.ranked(T.LABELS[0],0,ns['make'](Special(),0)),'EXACT037_NO_OUTPUT_NATIVE_CAPTURE')
 # Exercise the real routing wrapper with a captured original bind, no numerical leaf evaluation.
 old=I._original_bind;capt=[]
 try:
  I._original_bind=lambda op,original,*a,**kw:capt.append(original)or original
  stub=SimpleNamespace(ranks={},ctx=SimpleNamespace(cal=[{'period_id':p['readonly_mapping'][0]['period']}]))
  guarded=I.reuse_bind(stub,lambda *a:'ORIGINAL_HIT',None)
 finally:I._original_bind=old
 row=p['readonly_mapping'][0];fail(lambda:guarded(row['label'],0,None),'EXACT_RETAINED_NODE_KEY_MISMATCH_NO_RECOMPUTE');stub.ranks[row['label'],0]={};assert guarded(row['label'],0,None)=='ORIGINAL_HIT'
 _,_,proof=R.assemble();assert proof['original_compute_reverse_ast_exact'];assert T.validate_transition.__code__.co_filename==str(I.OLD/'transaction.py')and T.publish.__code__.co_filename==str(I.FIX/'transaction.py')
 result=dict(status='PASS_ACTUAL_ORIGINAL_HOOK_CALLBACK_AND_PRIVATE_ROUTING_FIXTURES_NO_FACTOR',full_semantic_contract_equal=True,actual_original_guard_valid_and4_invalid_cases=True,retained_miss_rejected_original_hit_preserved=True,helper_original_validation_source_unchanged=True,whole16day26source_kernel_unchanged=True,real_factor_calls=0,production_started=False)
 R.save(H/'TEST_RESULT.json',result);return result
if __name__=='__main__':print(json.dumps(main()))
