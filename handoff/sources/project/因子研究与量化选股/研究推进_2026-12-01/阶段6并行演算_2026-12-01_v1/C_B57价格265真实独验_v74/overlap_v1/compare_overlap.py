"""Optional fixed-202012 regression. Neither generation feeds C74 expectations."""
from collections import Counter
from datetime import datetime
import gzip
from hashlib import sha256
from io import BytesIO
import json
import math
import os
from pathlib import Path
import resource
import sys
import time

H=Path(__file__).resolve().parent
C=H.parent
N=C.parent
Q=N.parents[1]
ROOT=Q/'中控/新中控接手_2026-12-01'
B57=N/'B_PRICE265跨日期真实计算试点_v57'
R='computed_pilot_v1'
NATIVES={107345,108317,108939}
PERIOD='2020-12-31'
reads=[]
used=set()
cap={'control':8<<20,'older':2<<20,'new_projection':3<<20}
totals=Counter()


def buffer(p,sha,lane='control',size=None):
    p=Path(p)
    assert p not in used
    n=p.stat().st_size
    assert (size is None or size==n) and totals[lane]+n<=cap[lane]
    raw=p.read_bytes()
    got=sha256(raw).hexdigest()
    used.add(p)
    totals[lane]+=len(raw)
    reads.append(dict(path=str(p),bytes=len(raw),sha256=got,lane=lane))
    assert len(raw)==n and got==sha,p
    return raw


def pinned(p,lane='control'):
    return buffer(p['path'],p['sha256'],lane,p.get('bytes'))


def jsonlines(buf, max_total):
    end=0
    with gzip.GzipFile(fileobj=BytesIO(buf)) as f:
        while line:=f.readline(8<<20):
            end+=len(line)
            assert end<=max_total and line.endswith(b'\n')
            yield json.loads(line)


def decode(x):
    if type(x)is list:return [decode(y) for y in x]
    if type(x)is not dict:return x
    if '$d47' not in x:return {k:decode(v) for k,v in x.items()}
    assert set(x)=={'$d47','value'},x.get('$d47')
    if x['$d47'] in ('datetime','date'):return x['value']
    assert x['$d47']=='float64_hex',x.get('$d47')
    y=float.fromhex(x['value'])
    assert math.isfinite(y)
    return y


def key(r):
    return r['source_id'],r['security_id'],r['component_id']


def timevalue(x):
    return datetime.fromisoformat(x) if x is not None else None


def rawbits(x):
    return x.hex() if type(x)is float else x


def main():
    start=time.monotonic()
    ready=json.loads(buffer(C/'expectations_freeze.json','a35f4220d5e6d1cbc9bbcbf63fd50d42663eda4d389c0dae131ee01f0f8febea'))
    assert ready['input_io']['producer_results']==0
    scope=json.loads(pinned(ready['expectations']['scope_and_rules.json']))
    refs=scope['calendar']
    assert refs[0]['date']=='1997-12-31' and sum(x['date']<=PERIOD for x in refs)==5789
    oldscope=json.loads(buffer(ROOT/'统一REAL已验八类当前产物索引_v1.json','5de014bc68a3a33b9953ff2acfefb9c4757847d92df405914d5342b6538f20fd'))['families']['PRICE265']
    assert len(oldscope['parts'])==4 and oldscope['rows']==948
    accept=json.loads(pinned(oldscope['acceptance']))
    assert type(accept)is dict
    oc=json.loads(pinned(oldscope['commit']))
    assert len(oc['parts'])==4
    live=json.loads(buffer(B57/'delivery_manifest.json','fd83b7ded6437297f1606493081e9ab5e19484ed9ae9f47648c23f2f35616487'))
    fp={r['relative_path']:r for r in live['files']}
    old_plan_pin=next(r for r in json.loads(pinned(ready['run_receipt']))['read_ledger'] if r['path'].endswith('/C_REAL价格265共享接入_v44/plan.json'))
    old_plan=json.loads(buffer(old_plan_pin['path'],old_plan_pin['sha256_actual'],size=old_plan_pin['bytes']))
    assert set(old_plan['source_ids'])==set(oldscope['sources'])==set(scope['routes'])
    # Old and new registered profiles use the same selected kernels, exact
    # parameters and full starting calendar for this common endpoint. Seed dates
    # are proven from the pinned original source dispatch; old row types alone
    # do not carry seed witnesses.
    for sid,r in scope['routes'].items():
        assert old_plan['records'][sid]['selected_route_id']==r['route_id']
        assert old_plan['records'][sid]['parameters']==r['parameters']
    old={}
    for p in oldscope['parts']:
        b=pinned(p,'older')
        for r in jsonlines(b,96<<20):
            assert r['origin']=='REAL' and r['period_id']=='202012' and r['native_security_id'] in NATIVES
            k=key(r)
            assert k not in old
            # Keep only the fields needed for this overlap. No other family is opened.
            fields=('source_version','project_version','parameters','signal_available_at','latest_input_available_at',
                    'raw_value','raw_kind','state','unit_basis','dependency_locator','actual_published_at','actual_available_at')
            old[k]={v:decode(r[v]) for v in fields}
    assert len(old)==948
    counts=Counter()
    diff=Counter()
    diffs=[]
    seen=set()
    for pid in sorted(NATIVES):
        name=f'{R}/{pid}_{PERIOD}.jsonl.gz'
        q=fp[name]
        commit=fp[name.removesuffix('.jsonl.gz')+'.commit.json']
        bound=json.loads(buffer(B57/commit['relative_path'],commit['sha256'],size=commit['bytes']))
        assert (bound['compressed_sha256'],bound['compressed_bytes'])==(q['sha256'],q['bytes'])
        b=buffer(B57/name,q['sha256'],'new_projection',q['bytes'])
        for r in jsonlines(b,bound['plain_bytes']):
            k=key(r)
            assert r['origin']=='REAL' and r['period_id']==PERIOD and r['native_security_id']==pid
            assert k in old and k not in seen
            seen.add(k)
            e=old[k]
            rule=scope['routes'][k[0]]
            different={}
            for f in ('source_version','project_version','parameters','actual_published_at','actual_available_at'):
                if r[f]!=e[f]:different[f]=[e[f],r[f]]
            for f in ('signal_available_at','latest_input_available_at'):
                if timevalue(r[f])!=timevalue(e[f]):different[f]=[e[f],r[f]]
            if r['route_id']!=rule['route_id']:different['route_id']=[rule['route_id'],r['route_id']]
            if rule.get('seed') and r['seed_identity']['seed_date']!=rule['seed']:
                different['seed']=[rule['seed'],r['seed_identity']['seed_date']]
            newkind=r['scalar_kind']
            oldkind='float64' if e['raw_kind']=='float' else e['raw_kind']
            if oldkind!=newkind:different['kind']=[oldkind,newkind]
            oldroles=Counter(x[1] for x in e['dependency_locator'] if type(x)is list and len(x)==2) if type(e['dependency_locator'])is list else None
            newroles=Counter(x.rsplit(':',1)[1] for x in r['dependency_locators'])
            if oldroles!=newroles:different['leaf_role_counts']=[oldroles,newroles]
            newunit=r.get('output_unit',r.get('unit','BOUND_SOURCE_COMPONENT_UNITS'))
            if newunit!=e['unit_basis']:different['unit']=[e['unit_basis'],newunit]
            if not different:
                counts['same_profile_and_leaf_roles']+=1
            if r['status']!=e['state']:different['state']=[e['state'],r['status']]
            if rawbits(e['raw_value'])!=rawbits(r['raw']):
                different['raw_bits']=[rawbits(e['raw_value']),rawbits(r['raw'])]
                if all(type(x)is float for x in (e['raw_value'],r['raw'])):
                    different['absolute_delta']=abs(e['raw_value']-r['raw'])
            counts['keys']+=1
            counts['same_raw_bits']+='raw_bits' not in different
            counts['same_state']+='state' not in different
            if different:
                diff.update(f for f in different if f!='absolute_delta')
                diffs.append(dict(key=k,differences=different))
    assert seen==old.keys() and counts['keys']==948 and totals['new_projection']==2124750
    original=18197387
    assert original+totals['new_projection']<=24<<20
    result=dict(status='MATCH_LIMITED_OVERLAP' if not diff else 'OVERLAP_DIFFERENCES_RETAINED',
                counts=dict(counts),diff_counts=dict(diff),first_comparison_producer_bytes=original,
                first_plus_overlap_producer_bytes=original+totals['new_projection'],reads=reads,read_totals=dict(totals),
                scope='202012 common three native classes only. Locators compare field counts because old grid indices are not physical ordinals.',
                old_values_used_as_expectations=False,original_payload_opens=0,math_kernel_calls=0,effect_tests=0,
                pid=os.getpid(),rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,seconds=time.monotonic()-start)
    for n,o in [('result.json',result),('differences.json',diffs)]:
        with (H/n).open('x') as f:json.dump(o,f,indent=2,ensure_ascii=False);f.write('\n')
    print(json.dumps({k:result[k] for k in ('status','counts','diff_counts','read_totals','pid','rss_bytes')}),flush=True)
    return 2 if diff else 0


if __name__=='__main__':
    sys.exit(main())
