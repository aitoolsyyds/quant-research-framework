"""Metadata-only private original finite188 binding. No compute CLI is exposed."""
from pathlib import Path
from types import FunctionType
import ast,importlib.util,json,hashlib,math
H=Path(__file__).resolve().parent;G=H.parent;OWNER=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2025/ns1'
def doc(p):return json.loads(Path(p).read_text())
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(r):assert pin(r['path'])==r,'PIN_DRIFT';return Path(r['path'])
def module(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def validate_owner(owner,req):
 assert Path(owner)==OWNER and req['year']=='2025'and req['bucket']==27 and req==doc(OWNER/'requests/109467.json'),'EXACT_2025_ORIGINAL_OWNER_REQUEST'
def remaining(records=(),old_ref=None):
 p=doc(H/'PLAN.json');ref=old_ref or p['original_failed_compute'];assert ref==p['original_failed_compute'],'ORIGINAL_FAILED_CHARGE_CANNOT_DISAPPEAR';old=doc(checked(ref));assert old['pid']==19298 and old['native_exit']==-15 and old['source']=='OWN_SUBPROCESS_WAIT'and old['reason']=='RESOURCE_OR_TIME_LIMIT'and old['seconds']==p['old_segment001_charge_seconds']>0
 charge=old['seconds'];seen=set()
 for r in records:
  assert r['segment']==1 and r['charge_id']not in seen and r['kind']in ['prepare','finite','recursive','storage'],'EXACT_SEGMENT001_CHARGE_OWNER'
  seen.add(r['charge_id']);v=r['seconds'];assert type(v)in[int,float]and math.isfinite(v)and v>=0;charge+=v
 assert charge<7200,'ORIGINAL_SEGMENT_COMPUTE_BUDGET_EXHAUSTED'
 return 7200-charge

def candidate():
 p=doc(H/'PLAN.json')
 for r in p['source_pins']:checked(r)
 validate_owner(p['original_owner'],doc(OWNER/'requests/109467.json'));remaining()
 launch=doc(G/'technical_109467_2025_execution_v1/LAUNCH.json');assert launch['original_production_release']==pin(OWNER/'PRODUCTION_RELEASE.json'),'ACTUAL_FAILED_PRODUCTION_RELEASE_BINDING'
 oldexit=doc(checked(p['original_failed_cli']));assert oldexit['pid']==launch['pid']==19277 and oldexit['identity']==launch['identity'] and oldexit['native_exit']==1,'ACTUAL_FAILED_CLI_CHAIN'
 req=doc(OWNER/'requests/109467.json');scope=doc(OWNER/'runs/109467/SCOPE.json');assert scope['input']==req['input_manifest_sha256'] and scope['schedule']==req['target_sha256'] and scope['scope']==[109467]and scope['chunk_days']==4,'EXACT_SOURCE_CHECKPOINT_METADATA_BINDING'
 v3=module(G/'technical_finite209_remaining_queue_v3/api.py','_exact2025_finite188_factory');ns,proof=v3.bound(H)
 assert ns['HERE']==H,'PRIVATE_SCOPE_OWNER';ns['OLD']=OWNER
 template=Path(ns['TEMPLATE'])if 'TEMPLATE'in ns else G/'technical_finite_first8_preparation_v1/recover.py'
 raw=template.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='context');original=ast.get_source_segment(raw,node);text=original
 changes=[("assert shared[:8]==plan['sources'] and not set(plan['sources']).intersection(rec),'EXACT_FIRST8_ORIGINAL_EFFECTIVE_ORDER'","finite=[s for s in allids if s not in rec]\n assert plan['sources']==finite and len(finite)==len(set(finite))==188,'EXACT_FROZEN_FULL_FINITE188'"),('assert len(raw)==6794','assert len(raw)==7044')]
 for a,b in changes:assert text.count(a)==1;text=text.replace(a,b)
 reverse=text
 for a,b in reversed(changes):assert reverse.count(b)==1;reverse=reverse.replace(b,a)
 assert ast.dump(ast.parse(reverse),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False)
 exec(compile(text,str(template)+':2025_owner7044_finite188_only','exec'),ns)
 # The actual original context/prepare may be called only by a later ROOT-supervised phase.
 # Compute stays unpublished: 2024 QA helper still needs exact2025 private metadata binding.
 ns.pop('compute',None)
 return ns,dict(finite188_factory_proof=proof,context_reverse_AST_exact=True,unchanged_math_calls=True,old_owner=str(OWNER),checkpoint_rows=7044,finite_sources=188,components=209,compute_entry_exposed=False,full_recursive77_required=True)

def main():
 assert __import__('sys').argv[1:]==['metadata'],'NO_FACTOR_EXECUTION_ENTRY'
 ns,proof=candidate();p=doc(H/'PLAN.json');print(json.dumps(dict(status='SOURCE_BINDING_AND_AST_METADATA_ONLY_NOT_INPUT_PAYLOAD_QA',proof=proof,original_gold_cases=len(p['original_gold_keys']),first_block_finite_cases=p['first_block_finite_sample_keys'],remaining_segment001_seconds=remaining(),formula_calls=0)))
if __name__=='__main__':main()
