"""Capture the exercised transitive public code and control files with no legacy value reads."""
import os,sys,json
from collections import Counter
from pathlib import Path

from runner import H,B,official_shape,raw_pin,stack,write_json
import test_public

ROOT=B.parents[2]
opened=Counter()
CHECKPOINT=B/'B_REAL财报162共享接入_v36/public_metadata_checkpoint'
checkpoint_pin, checkpoint_raw=raw_pin(CHECKPOINT/'index.json')
assert checkpoint_pin['sha256']=='b84fb531c88842561ddb8b439981175f04f5fba313a1a502904f595b2db007e1'
aliases={Path(v['local_path']):v for v in json.loads(checkpoint_raw)
         if Path(v['local_path']).parent==CHECKPOINT and Path(v['original_path']).suffix in ('.json','.py')
         and Path(v['local_path']).name==v['sha256']+'.bin'}

def trace(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(ROOT) or p.is_relative_to(H) or p.is_relative_to(ROOT/'.venv-qlib'):
        return
    text=str(p)
    if (p.suffix not in ('.py','.json') and p not in aliases) or any(tag in text for tag in (
            '/run_v1/committed/','/candidate_facts','/pilot_rows','/raw_results','/dependency_windows.json',
            '/input_contexts.json','/raw_values','/actual_run','/retired_value')):
        raise ValueError('D92_ARTIFICIAL_PHASE_FORBIDDEN_DEPENDENCY:'+text)
    opened[text]+=1

def main():
    sys.addaudithook(trace)
    plan=json.loads((H/'execution_plan.json').read_bytes())
    official_shape(plan)
    orig=test_public.write_json
    test_public.write_json=lambda path,x:orig(path.with_name('artificial_result_traced.json'),x)
    test_public.go(plan,stack(plan))
    frozen=dict(opened)
    pins=[dict(raw_pin(Path(path))[0],observed_opens=n) for path,n in sorted(frozen.items())]
    for p in pins:
        if Path(p['path']) in aliases:
            assert p['sha256']==aliases[Path(p['path'])]['sha256'] and p['bytes']==aliases[Path(p['path'])]['bytes']
    assert any(p['path'].endswith('/D_财报原生版本证据修复_v60/runner.py') for p in pins)
    assert any(p['path'].endswith('/D_财报非依赖通知解除修复_v51/adapter.py') for p in pins)
    assert sum(p['bytes']*p['observed_opens'] for p in pins)<64<<20
    write_json(H/'transitive_public_controls.json',dict(status='EXACT_ARTIFICIAL_KERNEL_PATH_PUBLIC_IO',
      observed_members=pins,unique_count=len(pins),observed_bytes=sum(p['bytes']*p['observed_opens'] for p in pins),
      protected_financial_payload_reads=0,actual_formula_mode='ARTIFICIAL_ONLY'))
    print('D92_PUBLIC_TRACE',os.getpid(),len(pins),sum(p['bytes']*p['observed_opens'] for p in pins),flush=True)

if __name__=='__main__':main()
