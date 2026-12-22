from pathlib import Path
from types import FunctionType,SimpleNamespace
import sys,json,os
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
cfg,p,l=api.config();ns,_,proof=api.bound();assert ns['guard'].budget_metadata.output_cap==1<<30 and ns['guard'].budget_metadata.disk_reserve==40<<30
assert ns['compute'].__code__.co_code==api.OLD.bound('partial69')[0]['compute'].__code__.co_code and len(p['sources'])==77 and p['keys']==107
base=api.remaining(api.scope(),p,'compute');assert base['already_used_seconds']==5.216391958994791
root=H/'fixture';root.mkdir(exist_ok=False);scope=root/'native_metadata';scope.mkdir();task='profile.fixture';(scope/'recover.py').write_text("import json,os\nfrom pathlib import Path\nPath(__file__).with_name('FIXTURE_RESULT.json').write_text(json.dumps(dict(pid=os.getpid(),fixture_only=True)))\n")
fn=api.make_phase();fn.__globals__['time_budget'].remaining=lambda*args:dict(original_block='block_236',lane='compute',original_limit_seconds=7200.0,already_used_seconds=5.216391958994791,remaining_seconds=7194.783608041005,charged_sources=[])
fn.__globals__['api'].total_bytes=lambda p:0;fn(scope,dict(task=task,id='block_236'),'compute');d=scope/'native'/task;a=api.doc(d/'compute.launch.json');e=api.doc(d/'compute.exit.json');budget=api.doc(d/'compute.time_budget.json');assert a['rss_cap']==2<<30 and e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT';api.patched_validator()(a,e,a['argv'],budget)
# High peak acceptance is validator-only synthetic: no 1.5GiB allocation or success claim.
api.patched_validator()(a,e|dict(peak_sampled_rss=1536<<20),a['argv'],budget)
try:api.patched_validator()(a|dict(rss_cap=1<<30),e,a['argv'],budget)
except AssertionError:pass
else:raise AssertionError('OLD_CAP_RECEIPT_ACCEPTED')
try:api.patched_validator()(a,e|dict(peak_sampled_rss=(2<<30)+1),a['argv'],budget)
except AssertionError:pass
else:raise AssertionError('OVER2G_ACCEPTED')
api.save(H/'TEST_RESULT.json',dict(status='REAL_METADATA_NATIVE2G_AND_VALIDATOR_PROFILE0_NO_FORMULA',pid=os.getpid(),launch=api.pin(d/'compute.launch.json'),exit=api.pin(d/'compute.exit.json'),profile=cfg['resource_profile'],new_tree_cap=a['rss_cap'],year_cap=ns['guard'].budget_metadata.output_cap,block_cap=l['technical_block_active_bytes'],original_time_debit=base['already_used_seconds'],formula_calls=0,actual_factor_peak_unverified=True));print('PROFILE_NATIVE_AND_VALIDATOR0')
