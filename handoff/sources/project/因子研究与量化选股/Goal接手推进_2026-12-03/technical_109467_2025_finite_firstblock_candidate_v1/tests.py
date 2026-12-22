from pathlib import Path
import importlib.util,json
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_candidate2025_only_binding',H/'binding.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
p=m.doc(H/'PLAN.json');ns,proof=m.candidate();assert ns['OLD']==m.OWNER and ns['HERE']==H and len(p['sources'])==188 and len(p['recursive_sources'])==77
assert p['original_geometry']['first_block_days']==['2025-12-30','2025-12-31'] and len(p['blocks'])==63 and sum(len(b['days'])for b in p['blocks'])==250
assert len(p['original_gold_keys'])==16 and len(p['first_block_finite_sample_keys'])==1
assert m.remaining()==7200-p['old_segment001_charge_seconds']
assert m.remaining([dict(segment=1,charge_id='fixture',kind='finite',seconds=12)])==m.remaining()-12
rejects=0
def bad(fn):
 global rejects
 try:fn()
 except AssertionError:rejects+=1
 else:raise AssertionError('NEGATIVE_ACCEPTED')
r=m.doc(m.OWNER/'requests/109467.json')
bad(lambda:m.validate_owner(m.OWNER.parent.parent/'2024/ns1',r));bad(lambda:m.validate_owner(m.OWNER,r|dict(year='2024')))
bad(lambda:m.remaining(old_ref=dict(path='wrong_budget_owner',bytes=0,sha256='x')))
bad(lambda:m.remaining([dict(segment=2,charge_id='wrongsegment',kind='finite',seconds=1)]))
bad(lambda:m.remaining([dict(segment=1,charge_id='allremaining',kind='finite',seconds=m.remaining())]))
z=dict(segment=1,charge_id='same',kind='prepare',seconds=1);bad(lambda:m.remaining([z,z]));bad(lambda:m.remaining([z|dict(seconds=-1)]))
print(json.dumps(dict(status='METADATA_AST_REAL_FAILED_CHARGE_AND_BINDING_NEGATIVES0',negatives=rejects,formula_calls=0,input_checkpoint_decoded=False)))
