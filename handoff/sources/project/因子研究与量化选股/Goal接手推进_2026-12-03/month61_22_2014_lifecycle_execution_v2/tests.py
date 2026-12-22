"""Compile exact adapter changes and exercise actual checkpoint init on tiny metadata.
No source formula, real state write, spawn or original output write.
"""
from pathlib import Path
from types import SimpleNamespace
import ast,tempfile,importlib.util,json
from recovery_common import *
from assemble import assemble
source=assemble();tree=ast.parse(source)
contracts_path=PIPE/'scheduler_v2/contracts.py';cs=importlib.util.spec_from_file_location('_checkpoint2_original_contracts_digest',contracts_path);cm=importlib.util.module_from_spec(cs);cs.loader.exec_module(cm)
need(digest(['中文',str(H/'entry.py')])==cm.digest(['中文',str(H/'entry.py')]),'EXACT_NATIVE_COMMAND_CANONICAL_DIGEST')
need('os.environ["PIPELINE_TASK_IDENTITY"] == RECOVERY_NODE["identity"]'in source,'NEW_RUNTIME_GUARD_REQUIRED')
env,=[n for n in tree.body if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='env'for t in n.targets)]
kw={k.arg:ast.unparse(k.value)for k in env.value.keywords};need(kw['identity']=="node['identity']"and kw['mode']=="'checkpoint'"and kw['index']=='2'and kw['settled_compute']=='2','EXPLICIT_INTERNAL_LOGICAL_CHECKPOINT2')
need(not any(isinstance(n,ast.Subscript)and isinstance(n.ctx,ast.Store)and ast.unparse(n.value)=='os.environ'for n in ast.walk(tree)),'MUST_NOT_SPOOF_OS_RUNTIME_IDENTITY')
need('if phase == "compute" else annual.independent'in source,'ORIGINAL_CHECKER_REQUIRED')
# Real original checkpoint.init enforces old scope; test only temp tiny controls.
p=PIPE/'runtime_multifamily_v1/checkpoint_v1/checkpoint.py';s=importlib.util.spec_from_file_location('_lifecycle_artificial_checkpoint_test',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
with tempfile.TemporaryDirectory()as td:
 out=Path(td).resolve()/'out';identity=dict(task_id='ARTIFICIAL',task_identity='OLD_LOGICAL',version=1);env=dict(task='ARTIFICIAL',identity='OLD_LOGICAL',index=1,pid=1,group=1,mode='fresh')
 # init stamps actual pid/pgrp itself and doesn't require pretend live identity.
 m.init(out,identity,env);old=(out/'scope.json').read_bytes();env.update(index=2,mode='checkpoint');m.init(out,identity,env)
 need((out/'scope.json').read_bytes()==old and (out/'producer_attempts/001/started.json').exists()and(out/'producer_attempts/002/started.json').exists(),'OLD_SCOPE_ATTEMPT1_PRESERVED')
 bad=dict(env,index=3,identity='NEW_RUNTIME')
 try:m.init(out,identity,bad)
 except ValueError:pass
 else:raise AssertionError('RUNTIME_IDENTITY_CANNOT_DIRECTLY_IMPERSONATE_LOGICAL_SCOPE')
print('PASS exact fresh→checkpoint2 assembly, explicit identities and actual original checkpoint metadata isolation/preservation')

import run as recovery_run
m=recovery_run.native_supervisor();interfaces=recovery_run.validate_interfaces(m)
need(callable(recovery_run.process_identity)and not hasattr(m,'process_identity'),'EXPLICIT_API_NOT_MISSING_MODULE_ATTRIBUTE')
current=recovery_run.process_identity(__import__('os').getpid());need(isinstance(current,tuple)and len(current)==2,'ACTUAL_PROCESS_IDENTITY_READ_INTERFACE')
need(not (H/'native_run').exists(),'INTERFACE_TEST_MUST_NOT_CREATE_NATIVE_RUN')
print('PASS actual native_supervisor and registered process_identity interfaces without spawn')
