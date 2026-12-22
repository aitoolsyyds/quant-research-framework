"""Run three independent native fixture processes and compare every result field."""
from collections import Counter
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parent


def read(p):
    return json.loads(p.read_bytes())


def start(run,phase,label,*,real=False,expected=0):
    mode='--real' if real else '--fixture'
    cmd=[sys.executable,'-B',str(ROOT/'runner.py'),mode,'--phase',phase,'--run-dir',str(run)]
    p=subprocess.run(cmd,cwd=ROOT,capture_output=True,env=dict(os.environ,OPENBLAS_NUM_THREADS='2',
                     OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2'))
    with (run.parent/(label+'.log')).open('xb') as f:
        f.write(p.stdout+p.stderr)
    assert p.returncode==expected, (label,p.returncode,p.stderr.decode())
    for line in p.stdout.splitlines():
        print(line.decode(),flush=True)
    return dict(label=label,command=cmd,actual_native_exit=p.returncode,stdout=p.stdout.decode())


def indexed(path):
    rows={}
    with gzip.open(path,'rb') as f:
        for row in map(json.loads,f):
            key=(row['period_id'],row['native_security_id'],row['source_id'],row['component_id'])
            assert key not in rows
            rows[key]=row
    return rows


def price_leaves(obj):
    if type(obj) is dict:
        for v in obj.values():
            yield from price_leaves(v)
    elif type(obj) is list:
        for v in obj:
            yield from price_leaves(v)
    elif type(obj) is str:
        yield obj


def main():
    tag=sys.argv[1] if len(sys.argv)==2 else 'fixture_'+uuid4().hex
    run=ROOT/tag
    assert run.is_relative_to(ROOT) and not run.exists() and run.parent==ROOT
    commands=[start(run,'prefix',tag+'_prefix')]
    periods=lambda d:{p.name for p in d.iterdir()}
    assert periods(run/'shards')=={'2010','2019'}
    before={y:(run/'shards'/y/'features.jsonl.gz').read_bytes() for y in periods(run/'shards')}
    pre=read(run/'prefix_receipt.json')
    assert pre['combined_scope_keys']==183 and pre['years_newly_committed']==['2010','2019']
    commands.append(start(run,'resume',tag+'_resume'))
    resumed=read(run/'resume_receipt.json')
    assert resumed['years_newly_committed']==['2020'] and resumed['combined_scope_keys']==427
    assert all((run/'shards'/y/'features.jsonl.gz').read_bytes()==b for y,b in before.items())
    commands.append(start(run,'baseline',tag+'_baseline'))
    baseline=read(run/'baseline_receipt.json')
    assert baseline['years_newly_committed']==['2010','2019','2020']
    assert resumed['run_id']==pre['run_id']==baseline['run_id']
    assert len({x['pid'] for x in (pre,resumed,baseline)})==3
    commands.append(start(run,'resume',tag+'_idempotent'))
    assert '"context_calls": 0' in commands[-1]['stdout']
    merged={}
    namespaces=set()
    all_leaves=0
    public_families=set()
    byte_equal=[]
    for y in sorted(periods(run/'shards')):
        s=run/'shards'/y/'features.jsonl.gz'
        b=run/'baseline'/y/'features.jsonl.gz'
        found,expected=indexed(s),indexed(b)
        assert found.keys()==expected.keys() and s.read_bytes()==b.read_bytes()
        byte_equal.append(y)
        for k,x in found.items():
            z=expected[k]
            assert x==z
            if x['raw_value'] is not None:
                assert type(x['raw_value']) is float and struct.pack('>d',x['raw_value'])==struct.pack('>d',z['raw_value'])
            assert x['latest_input_available_at']==z['latest_input_available_at']
            assert x['dependency_locators']==z['dependency_locators'] and x['physical_month_dependencies']==z['physical_month_dependencies']
            assert x['actual_published_at'] is x['actual_available_at'] is None
            for leaf in price_leaves([x['dependency_locators'],x['physical_month_dependencies']]):
                m=re.match(r'SYNTHETIC_A61:P:([12])(?::[0-9]+){6}:(high|low|close|closeadj|closeunadj|volume)$',leaf)
                if m:
                    namespaces.add(int(m[1]))
                    all_leaves+=1
                for ref in ('FF3','RF'):
                    if leaf.startswith(f'SYNTHETIC_A61:{ref}:FIXTURE:'):
                        public_families.add(ref)
            merged[k]=x
    assert len(merged)==427 and len({k[2] for k in merged})==61
    assert namespaces=={1,2} and all_leaves>1000 and public_families=={'FF3','RF'}
    assert {x['origin'] for x in merged.values()}=={'ARTIFICIAL_NATIVE_SHAPE'}
    states=Counter(x['state'] for x in merged.values())
    assert all(states[k]>0 for k in ('FINITE','SOURCE_NULL','HELD'))
    late=merged['202001',800027,'OSAP:2026.10:Price','raw']
    assert late['state']=='HELD' and late['raw_value'] is None and late.get('rejected_future_dependency_clock')
    high=merged['202012',800027,'OSAP:2026.10:High52','raw']
    assert high['state']=='FINITE'
    assert all(x['raw_value'] is None for x in merged.values() if x['state']!='FINITE')

    # Simulate a torn prefix by flipping a compressed byte in a separate fixture copy.
    bad=ROOT/(tag+'_bad')
    shutil.copytree(run,bad)
    f=bad/'shards/2019/features.jsonl.gz'
    raw=f.read_bytes()
    pos=len(raw)//2
    fail=raw[:pos]+bytes([raw[pos]^255])+raw[pos+1:]
    f.write_bytes(fail)
    commands.append(start(bad,'resume',tag+'_corrupt_prefix',expected=1))
    assert f.read_bytes()==fail and list(bad.glob('failed_resume_*.json'))
    # With no actual release, the REAL entry must reject before any data opens.
    denied=ROOT/(tag+'_unreleased')
    commands.append(start(denied,'prefix',tag+'_unreleased_real',real=True,expected=1))
    neg=read(next(denied.glob('failed_prefix_*.json')))
    assert 'A69_REAL_CALCULATION_AWAITING_CONTROLLER_RUN_RELEASE' in neg['traceback']
    assert all(e['category']=='control' for x in (pre,resumed,baseline,neg) for e in x['read_events'])

    evidence=dict(run_id=pre['run_id'],fixture_parent=str(run),pid=os.getpid(),commands=commands,
         raw_keys=len(merged),sources=61,year_shards_gzip_byte_exact=byte_equal,float64_and_all_fields_equal=len(merged),
         states=states,fixture_price_leaf_references=all_leaves,namespaces=sorted(namespaces),
         public_models=sorted(public_families),late_price_held=True,proved_price_null_high52_finite=True,
         real_input_opens=0,actual_source_stores_read=0,
         old_prefix_gzip_sha256={k:sha256(v).hexdigest() for k,v in before.items()},
         max_engine_rss=max(x['peak_rss_bytes'] for x in (pre,resumed,baseline)))
    out=ROOT/(tag+'_comparison.json')
    with out.open('x',encoding='utf8') as dest:
        json.dump(evidence,dest,indent=2,sort_keys=True)
        dest.write('\n')
    print(json.dumps(dict(stage='A69_ARTIFICIAL_RECOVERY_VERIFIED',pid=os.getpid(),
                          raw_keys=len(merged),sources=61,states=states,real_opens=0,path=str(out))),flush=True)


if __name__=='__main__':
    main()
