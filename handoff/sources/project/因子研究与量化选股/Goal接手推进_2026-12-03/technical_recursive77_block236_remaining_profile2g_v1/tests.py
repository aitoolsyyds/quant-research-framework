from pathlib import Path
import sys,json,ast
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
c,p,full,l=api.config();assert p['days']==['2024-12-11','2024-12-10','2024-12-09']and '2024-12-12'not in p['days']and p['keys']==321 and full['keys']==428 and len(p['sources'])==77
ns,_,proof=api.bound();assert ns['compute'].__code__.co_code==api.F.bound()[0]['compute'].__code__.co_code and ns['guard'].budget_metadata.output_cap==1<<30
fn,facade=api.merge_function();assert fn.__globals__['api']is facade and callable(fn.__globals__['MIXED_SOURCE_CHAINS'])
a=api.remaining(api.numerical(),p,'compute');b=api.remaining(api.numerical(),p,'storage');assert abs(a['already_used_seconds']-795.7691655429662)<1e-8 and abs(b['already_used_seconds']-133.51421979197767)<1e-8
# Real adopted finite pins and chain can be read without formula or new canonical results.
f=api.doc(api.checked(full['finite_storage']));assert f['keys']==836
for ref in f['tables'].values():api.checked(ref)
for ref in c['chain']:
 cm=api.doc(api.checked(ref));assert cm['window']==full['window']
 for r in cm['tables'].values():api.checked(r)
for wrong in [H/'wrong_owner',api.merged_scope()]:
 try:api.remaining(wrong,p,'compute')
 except AssertionError:pass
 else:raise AssertionError('WRONG_SCOPE_ALLOWED')
try:api.mixed_gate()
except FileNotFoundError:pass
else:raise AssertionError('MISSING_REAL_NEW3_SOURCE_ACCEPTED')
api.save(H/'TEST_RESULT.json',dict(status='REAL_PRIOR_ADOPTION_DEPENDENCY_BUDGET_AND_MIXED_STORE_AST0_NO_FORMULA',compute_remaining=a,storage_remaining=b,new_days=p['days'],new_keys=321,reused_keys=107,full_keys=428,finite_keys=836,prior_chain_count=len(c['chain']),original_store_reverse_AST_exact=True,wrong_owner_rejected=True,missing_new3_actual_receipts_rejected=True,formula_calls=0));print('BLOCK236_CONTROL_AND_DEPENDENCIES0')
