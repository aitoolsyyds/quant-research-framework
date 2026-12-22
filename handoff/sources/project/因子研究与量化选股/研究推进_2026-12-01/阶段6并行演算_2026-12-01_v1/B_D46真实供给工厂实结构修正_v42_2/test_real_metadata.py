"""Real frozen control structure, original pure constructor; no numerical body or kernel."""
from copy import deepcopy
from pathlib import Path
import ast
import difflib
import hashlib
import json
import os
import resource
import sys
from context_factory import restore_daily_schedule, public_module, H, N

planpath=N/'B_D46真实供给工厂_v39/active_factory_plan.json'
raw=planpath.read_bytes()
assert hashlib.sha256(raw).hexdigest()=='f20a43bd5ca8a236c4aa3d59f8a013a3385537acca0960542d8fad1845fad98c'
plan=json.loads(raw);family=plan['families']['DYNAMIC34']
family_before=json.dumps(family,sort_keys=True,separators=(',',':'))
axis_pin=next(p for p in family['inputs']if p.get('phase')=='daily'and p['path'].endswith('prepared_axes.json'))
# This exact object contains only axes/pools/schedule/readset/aggregate summary control metadata.
# No NPZ, price field, factor output, or other numerical input body is opened.
numeric={p['path']for f in plan['families'].values()for p in f['inputs']if p['path']!=axis_pin['path']}
attempts=[]
def audit(event,args):
    if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
        path=str(Path(os.fsdecode(args[0])).resolve())
        if path in numeric:
            attempts.append(path);raise AssertionError('NO_NUMERIC_INPUT_BODY_B42')
sys.addaudithook(audit)
raw=Path(axis_pin['path']).read_bytes()
assert len(raw)==axis_pin['bytes']and hashlib.sha256(raw).hexdigest()==axis_pin['sha256']
axes=json.loads(raw)
assert set(axes)=={'version','native_axis','calendar','pools','schedule','source_readset','locator_rule','summary'}
expected=family['header_binding']['output_ids_by_source'].get('FORMULAIC101:033',family['header_binding']['output_ids'])
assert len(expected)==len(set(expected))==2590
runtime_path=N/'C_REAL动态截面34接入_v47/runtime.py'
runtime=public_module('_B42_PURE_REAL_CONTEXT',runtime_path)
oldpath=N/'B_D46真实供给工厂修正_v40/context_factory.py'
old=public_module('_B42_REPRODUCE_B40',oldpath)
checks=[]
def ck(ok,name):
    assert ok,name;checks.append(name)
def rejects(a,f,name):
    try:restore_daily_schedule(a,f)
    except (ValueError,KeyError,TypeError):checks.append(name)
    else:raise AssertionError(name)
try:old.restore_daily_schedule(axes,family)
except KeyError as e:ck(e.args==('signal',),'old_B40_real_family_KeyError_signal')
else:raise AssertionError('OLD_PREMISE_NOT_REPRODUCED')
try:runtime.RealContext(axes['native_axis'],axes['calendar'],axes['pools'],axes['schedule'],'daily')
except KeyError as e:ck(e.args==('period_id',),'old_B39_mapping_KeyError_period_id')
else:raise AssertionError('OLD_SHAPE_NOT_REPRODUCED')
single=restore_daily_schedule(axes,family)
ctx=runtime.RealContext(axes['native_axis'],axes['calendar'],axes['pools'],single,'daily',snapshots=[plan['snapshot']],input_refs=[])
ctx.reset(family['scope']['daily_observation_endpoint'])
ck(ctx.schedules==axes['schedule'],'actual_RealContext_ctor_reset_real_control_metadata')
ck(len(ctx.schedule['output_ids'])==2590 and set(ctx.schedule['output_ids'])==set(expected),'all2590_exact_output_metadata')
ck(ctx.schedule['asof_index']==252==len(ctx.cal)-1,'actual253_axis_endpoint252')
ck(single is axes['schedule']['2020-12-31'],'exact_map_selection_not_first')
for name,change in [
    ('missing_date',lambda a:a.update(schedule={})),
    ('wrong_only_date',lambda a:a.update(schedule={'2020-12-30':single})),
    ('multiple_dates',lambda a:a['schedule'].update({'2020-12-30':single})),
    ('wrong_inner_period',lambda a:a['schedule']['2020-12-31'].update(period_id='2020-12-30')),
    ('not_last_index',lambda a:a['schedule']['2020-12-31'].update(asof_index=251)),
    ('bool_index',lambda a:a['schedule']['2020-12-31'].update(asof_index=True)),
    ('wrong_signal',lambda a:a['schedule']['2020-12-31'].update(signal_available_at='2021-01-05T21:00:00+00:00')),
    ('naive_signal',lambda a:a['schedule']['2020-12-31'].update(signal_available_at='2021-01-04T21:00:00')),
    ('wrong_eligibility',lambda a:a['schedule']['2020-12-31'].update(eligibility_known_at='2021-01-05T21:00:00+00:00')),
    ('missing_output',lambda a:a['schedule']['2020-12-31'].update(output_ids=expected[:-1])),
    ('extra_output',lambda a:a['schedule']['2020-12-31'].update(output_ids=expected+['SHARADAR:999999999'])),
    ('duplicate_output',lambda a:a['schedule']['2020-12-31'].update(output_ids=expected+[expected[0]])),
    ('not_in_native_axis',lambda a:a.update(native_axis=[p for p in a['native_axis']if p!=expected[0]])),
    ('wrong_last_calendar',lambda a:a['calendar'][-1].update(period_id='2020-12-30'))]:
    bad=deepcopy(axes);change(bad);rejects(bad,family,name)
for name,change in [('missing_monthly_decision',lambda f:f['scope'].pop('monthly_decision')),
                     ('wrong_monthly_decision',lambda f:f['scope'].update(monthly_decision='2021-01-05T21:00:00+00:00')),
                     ('wrong_daily_endpoint',lambda f:f['scope'].update(daily_observation_endpoint='2020-12-30')),
                     ('wrong_scope_period',lambda f:f['scope'].update(period='202011'))]:
    bad=deepcopy(family);change(bad);rejects(axes,bad,name)
ck(json.dumps(family,sort_keys=True,separators=(',',':'))==family_before,'real_family_scope_and_header_binding_not_modified')
oldbytes=oldpath.read_bytes();newbytes=(H/'context_factory.py').read_bytes()
ck(hashlib.sha256(oldbytes).hexdigest()=='a1a8726af42790b0270ed5a66639ceaf493a1769a8a8e6949712bcde827128e3','B40_frozen_unchanged')
def outside_helper(raw):
    tree=ast.parse(raw);tree.body=[n for n in tree.body if not(isinstance(n,ast.FunctionDef)and n.name in ['restore_daily_schedule','aware_beta_reference'])]
    class UndoBeta(ast.NodeTransformer):
        def visit_Call(self,node):
            self.generic_visit(node)
            return node.args[0] if isinstance(node.func,ast.Name) and node.func.id=='aware_beta_reference' else node
    return ast.dump(UndoBeta().visit(tree),include_attributes=False)
ck(outside_helper(oldbytes)==outside_helper(newbytes),'all_other_B40_AST_exactly_unchanged')
ck(not attempts,'zero_numeric_body_attempts')
sink=public_module('_B42_SINK',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
sink.write_bytes('minimal.diff',''.join(difflib.unified_diff(oldbytes.decode().splitlines(True),newbytes.decode().splitlines(True),fromfile=str(oldpath),tofile=str(H/'context_factory.py'))).encode())
sink.write_json('public_result.json',dict(status='PASS_REAL_CONTROL_STRUCTURE_PURE_CONSTRUCTOR_ONLY',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),numeric_body_reads=0,factor_calls=0,numeric_body_attempts=attempts,control_axis_pin=axis_pin,control_axis_reads=1,control_axis_bytes=len(raw),real_family_plan_pin=dict(path=str(planpath),bytes=planpath.stat().st_size,sha256=hashlib.sha256(planpath.read_bytes()).hexdigest()),real_output_IDs=2590,calendar_points=253,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,factory_sha256=hashlib.sha256(newbytes).hexdigest(),boundary='Actual frozen family unchanged and actual exported axis/calendar/pool/schedule control only. No price/volume arrays, no Runtime/mathematical kernel instantiated.'))
print('PASS_B42_REAL_METADATA',len(checks),'PID',os.getpid())
