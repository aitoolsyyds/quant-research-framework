from pathlib import Path
import sys,json
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
p,l=api.config();compute,check,req,oracle,targets=api.bound();assert req['rss_cap']==2<<30 and req['output_cap']==1<<30 and req['arrow_cap']==128<<20 and len(targets[109467])==250
b=api.remaining(H,api.phase_plan('109467_segment001','compute'),'compute');assert b['already_used_seconds']==582.8121956250397 and b['remaining_seconds']==6617.18780437496
assert api.remaining(H,api.phase_plan('109467_segment002','compute'),'compute')['already_used_seconds']==0 and api.remaining(H,api.phase_plan('109467','check'),'check')['already_used_seconds']==0
try:api.remaining(H/'wrong',api.phase_plan('109467_segment001','compute'),'compute')
except AssertionError:pass
else:raise AssertionError('WRONG_OWNER_ALLOWED')
# Real original supervisor metadata child, cap2GiB; not a factor run.
root=H/'fixture';root.mkdir();(root/'recover.py').write_text("import os,json\nfrom pathlib import Path\nPath(__file__).with_name('RESULT.json').write_text(json.dumps(dict(pid=os.getpid(),fixture_only=True)))\n")
fn=api.make_phase();fn.__globals__['time_budget'].remaining=lambda*args:b;fn(root,api.phase_plan('109467_segment001','compute'),'compute');d=root/'native/109467_segment001';a=api.doc(d/'compute.launch.json');e=api.doc(d/'compute.exit.json');allocation=api.doc(d/'compute.time_budget.json');assert a['rss_cap']==2<<30 and e['native_exit']==0;api.F.patched_validator()(a,e,a['argv'],allocation)
api.save(H/'TEST_RESULT.json',dict(status='ORIGINAL_YEAR_BOUND_PROFILE_NATIVE2G_TIME_INHERITANCE0_NO_FORMULA',newcap=a['rss_cap'],yearcap=req['output_cap'],blockcap=req['arrow_cap'],source_checkpoint_rows=7044,keys=79000,samples=16,old_failed_time=b,launch=api.pin(d/'compute.launch.json'),exit=api.pin(d/'compute.exit.json'),wrong_owner_rejected=True,formula_calls=0));print('YEAR_PROFILE_METADATA_NATIVE0')
