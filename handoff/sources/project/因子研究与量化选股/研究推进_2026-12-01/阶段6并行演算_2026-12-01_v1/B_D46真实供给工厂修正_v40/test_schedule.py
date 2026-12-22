"""Artificial exported-shape fixtures + original pure RealContext constructor only."""
from pathlib import Path
from copy import deepcopy
import ast
import difflib
import hashlib
import json
import os
import resource
import sys
from context_factory import restore_daily_schedule, public_module, H, N

plan = json.loads((N/'B_D46真实供给工厂_v39/active_factory_plan.json').read_bytes())
body_paths = {pin['path'] for family in plan['families'].values() for pin in family['inputs']}
body_attempts = []
def audit(event, args):
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        path = str(Path(os.fsdecode(args[0])).resolve())
        if path in body_paths:
            body_attempts.append(path)
            raise AssertionError('NO_REAL_BODY_IN_B40')
sys.addaudithook(audit)
runtime_path=N/'C_REAL动态截面34接入_v47/runtime.py'
runtime=public_module('_B40_PURE_REAL_CONTEXT', runtime_path)
ids=['SHARADAR:990001','SHARADAR:990002']
calendar=[dict(period_id=d,close_at=close,input_ready_at=ready) for d,close,ready in [
    ('2020-12-29','2020-12-29T21:00:00+00:00','2020-12-30T21:00:00+00:00'),
    ('2020-12-30','2020-12-30T21:00:00+00:00','2020-12-31T21:00:00+00:00'),
    ('2020-12-31','2020-12-31T21:00:00+00:00','2021-01-04T21:00:00+00:00')]]
schedule=dict(period_id='2020-12-31',asof_index=2,signal_available_at='2021-01-04T21:00:00+00:00',
              output_ids=ids[:],eligibility_known_at='2020-12-31T21:00:00+00:00')
pools=[dict(members=ids[:],expected_members=ids[:],unknown_candidates=[],known_at=c['close_at'],bound=True)for c in calendar]
axes=dict(native_axis=ids,calendar=calendar,pools=pools,schedule={'2020-12-31':schedule})
family=dict(scope=dict(signal='2021-01-04T21:00:00+00:00'),header_binding=dict(output_ids=ids,output_ids_by_source={}))
checks=[]
def ck(ok,name):
    assert ok,name
    checks.append(name)
def rejects(a,name):
    try:restore_daily_schedule(a,family)
    except (ValueError,KeyError,TypeError):checks.append(name)
    else:raise AssertionError(name)

# Reproduce the old root failure using the actual source constructor, without any input body.
try:runtime.RealContext(ids,calendar,pools,axes['schedule'],'daily')
except KeyError as e:ck(e.args==('period_id',),'original_mapping_KeyError_period_id_reproduced')
else:raise AssertionError('OLD_SHAPE_DID_NOT_FAIL')
single=restore_daily_schedule(axes,family)
ctx=runtime.RealContext(ids,calendar,pools,single,'daily',snapshots=['ARTIFICIAL_ONLY'],input_refs=[])
ctx.reset('2020-12-31')
ck(ctx.schedules==axes['schedule'] and ctx.schedule==schedule,'actual_pure_RealContext_ctor_and_reset')
ck(ctx.ids==ids and ctx.cal==calendar and ctx.schedule['asof_index']==2,'axis_and_endpoint_kept')
ck(single is schedule,'no_copy_relabel_or_first_selection')
for name,change in [
    ('missing_date',lambda a:a.update(schedule={})),
    ('wrong_only_date',lambda a:a.update(schedule={'2020-12-30':schedule})),
    ('multiple_dates',lambda a:a['schedule'].update({'2020-12-30':schedule})),
    ('wrong_inner_period',lambda a:a['schedule']['2020-12-31'].update(period_id='2020-12-30')),
    ('not_last_index',lambda a:a['schedule']['2020-12-31'].update(asof_index=1)),
    ('bool_index',lambda a:a['schedule']['2020-12-31'].update(asof_index=True)),
    ('wrong_signal',lambda a:a['schedule']['2020-12-31'].update(signal_available_at='2021-01-05T21:00:00+00:00')),
    ('naive_signal',lambda a:a['schedule']['2020-12-31'].update(signal_available_at='2021-01-04T21:00:00')),
    ('wrong_eligibility',lambda a:a['schedule']['2020-12-31'].update(eligibility_known_at='2021-01-05T21:00:00+00:00')),
    ('missing_output',lambda a:a['schedule']['2020-12-31'].update(output_ids=ids[:1])),
    ('extra_output',lambda a:a['schedule']['2020-12-31'].update(output_ids=ids+['SHARADAR:990003'])),
    ('duplicate_output',lambda a:a['schedule']['2020-12-31'].update(output_ids=ids+[ids[0]])),
    ('not_in_native_axis',lambda a:a.update(native_axis=ids[:1])),
    ('wrong_last_calendar',lambda a:a['calendar'][-1].update(period_id='2020-12-30'))]:
    bad=deepcopy(axes);change(bad);rejects(bad,name)
before=deepcopy(axes);restore_daily_schedule(axes,family);ck(axes==before,'input_not_modified')
oldpath=N/'B_D46真实供给工厂_v39/context_factory.py';old=oldpath.read_bytes();new=(H/'context_factory.py').read_bytes()
ck(hashlib.sha256(old).hexdigest()=='3e3ade55366f406ac57ce72aae72849289292a54000302ae6a00ef0faadca6b8','B39_frozen_unchanged')
tree=ast.parse(new);tree.body=[node for node in tree.body if not(isinstance(node,ast.FunctionDef)and node.name=='restore_daily_schedule')]
class Undo(ast.NodeTransformer):
    def visit_Call(self,node):
        self.generic_visit(node)
        if isinstance(node.func,ast.Name)and node.func.id=='restore_daily_schedule':
            return ast.Subscript(value=ast.Name(id='axes',ctx=ast.Load()),slice=ast.Constant('schedule'),ctx=ast.Load())
        return node
ck(ast.dump(Undo().visit(tree),include_attributes=False)==ast.dump(ast.parse(old),include_attributes=False),'all_other_B39_AST_exactly_unchanged')
ck(not body_attempts,'zero_real_body_attempts')
sink=public_module('_B40_SINK',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
sink.write_bytes('minimal.diff',''.join(difflib.unified_diff(old.decode().splitlines(True),new.decode().splitlines(True),fromfile=str(oldpath),tofile=str(H/'context_factory.py'))).encode())
sink.write_json('public_result.json',dict(status='PASS_PUBLIC_EXPORTED_SHAPE_ACTUAL_PURE_CONSTRUCTOR',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),source_body_reads=0,factor_calls=0,body_attempts=body_attempts,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,fixture='ARTIFICIAL native IDs/calendar; exact date->schedule export shape; actual frozen RealContext class; Runtime/mathematical kernels never constructed',runtime_pin=dict(path=str(runtime_path),bytes=runtime_path.stat().st_size,sha256=hashlib.sha256(runtime_path.read_bytes()).hexdigest()),factory_sha256=hashlib.sha256(new).hexdigest()))
print('PASS_B40_SCHEDULE',len(checks),'PID',os.getpid())
