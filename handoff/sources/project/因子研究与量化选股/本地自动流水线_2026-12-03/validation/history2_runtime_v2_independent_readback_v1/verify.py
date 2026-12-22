"""Read back the finished History2 attempt without loading producer or source readers."""
import base64
from collections import Counter
from datetime import datetime
from decimal import Decimal, localcontext
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import resource
import sys
import zlib

HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[1]
RUN=PIPE/'history2_checkpoint_runtime_v2/real_201001_v2'
REAL=PIPE/'history2_checkpoint_runtime_v1/real_201001_v1'
SUPERVISOR='d7f69de531bd46ed8d98d65b3ab27a08'
CONTROL=PIPE/'cross26_qualification_shortcircuit_candidate/HISTORY2_FIRST_READSET.json'
PRESPEC=HERE.parent/'history2_reference_v1/PRESPECIFIED_READY.json'
READY_STATUS='CHECKED'
MEAN='OSAP:2026.10:MeanRankRevGrowth'
RD='OSAP:2026.10:RDAbility'
PROFILE='HISTORY2_STRICT_FIXED_SNAPSHOT_WITNESS_CANDIDATE_V1'
SOURCE_VERSION='9f053398c4995651d822e90d81526d0644c6f3e5'
UNITS={
    MEAN:('SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21','weightedordinalrank'),
    RD:('SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21','log-sales-growth perlogRDintensity slope'),
}
LEDGER={}


def require(test,name):
    if not test:
        raise ValueError(name)


def read(p,expected=None):
    require(not p.is_symlink() and p.resolve()==p and p not in LEDGER and p.stat().st_size<=128<<20,
            f'EXACT_READBACK_PATH:{p}')
    b=p.read_bytes()
    pin=dict(bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
    require(expected is None or (expected==pin if isinstance(expected,dict) else expected==pin['sha256']),
            f'CHECKPOINT_DIGEST:{p}')
    LEDGER[p]=pin
    return b


def doc(p,expected=None):
    return json.loads(read(p,expected))


def canonical(x):
    return (json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()


def key(r):
    return tuple(r[k] for k in ('period_id','source_id','security_id','signal_available_at'))


def rawval(x):
    if isinstance(x,dict) and x.get('$history2')=='decimal':
        return Decimal(x['value'])
    if isinstance(x,dict) and x.get('$history2')=='fraction':
        return Fraction(int(x['p'],16),int(x['q'],16))
    return x


def checked_paths(root, phase, commit):
    parts={}
    origin=root/phase
    for path,pin in commit['members'].items():
        p=origin/path
        require(p.is_relative_to(origin) and not p.is_symlink() and p.stat().st_size==pin['bytes'],
                f'COMMIT_PATH:{p}')
        name=p.name
        require(name not in parts,'UNIQUE_OUTPUT_MEMBER_NAME')
        parts[name]=(p,pin)
    return parts


def read_locator_dictionary(pack):
    require(pack['layout']=='LOCATOR_DICTIONARY_INTERNED_BITSETS_V2','EXPECTED_V2_LOCATOR_LAYOUT')
    names=pack['locators']
    require(len(names)==len(set(names)) and all(type(n) is str for n in names),'UNIQUE_CANONICAL_LOCATORS')
    width=(len(names)+7)//8
    bitsets=[]
    for item in pack['sets']:
        stream=zlib.decompressobj()
        bits=stream.decompress(base64.b64decode(item,validate=True),width+1)
        require(stream.eof and not stream.unused_data and not stream.unconsumed_tail and len(bits)<=width
                and int.from_bytes(bits,'little').bit_length()<=len(names),'EXACT_BITSET_BOUNDS')
        bitsets.append(bits)
    require(len(set(bitsets))==len(bitsets),'UNIQUE_INTERNED_SETS')
    meaningful={r['locator_set_id'] for r in pack['rows']}
    require(meaningful==set(range(len(bitsets))),'ALL_LOCATOR_SETS_USED')
    union=bytearray(width)
    calc=hashlib.sha256()
    membership=0
    for i in sorted(meaningful):
        b=bitsets[i]
        reduced=[name for j,name in enumerate(names) if j//8<len(b) and b[j//8]&(1<<(j%8))]
        calc.update(canonical([i,sorted(reduced)]))
        membership+=len(reduced)
        for j,v in enumerate(b):
            union[j]|=v
    require(int.from_bytes(union,'little').bit_count()==len(names),'NO_ORPHAN_LOCATORS')
    return dict(dictionary_count=len(names),interned_sets=len(bitsets),
                unique_set_locator_memberships=membership,canonical_all_sets_sha=calc.hexdigest())


def records(a,k):
    return {key(x):x for x in a},Counter(x[k] for x in a)


def inspect_numeric(exp, got):
    source=exp['source_id']
    want=rawval(exp['expected'])
    have=rawval(got['raw_value'])
    if source==MEAN:
        ratio=rawval(got['raw_exact_rational_diagnostic'])
        expected=Fraction(want)
        if Fraction(ratio)!=expected:
            return False
        with localcontext() as c:
            c.prec=80
            return have==Decimal(expected.numerator)/Decimal(expected.denominator)
    with localcontext() as c:
        c.prec=100
        bound=Decimal('1e-10')+Decimal('1e-8')*abs(Decimal(want))
        return abs(have-Decimal(want))<=bound


def main():
    launch=RUN/'supervisors'/SUPERVISOR
    terminal=doc(launch/'WAIT.json')
    require(terminal['status']=='EXITED' and terminal['pid']==terminal['sid']==97501,'NATIVE_SUPERVISOR_TERMINAL')
    compute_receipt=doc(RUN/'compute/attempts/1.json')
    check_receipt=doc(RUN/'check/attempts/1.json')
    binding=doc(RUN/'BINDING.json')['binding']
    ready=doc(RUN/'READY.json')
    require(ready['binding']==binding and ready['status']==READY_STATUS,'NATIVE_READY_IDENTITY')
    compute=doc(RUN/'compute/COMMIT.json')
    compare=doc(RUN/'check/COMMIT.json',ready['check'])
    expected=doc(RUN/'expected/COMMIT.json')
    adopt=doc(RUN/'ADOPTION.json')
    require(adopt['source']==str(REAL) and adopt['binding']==binding and adopt['original_source_reads']==0
            and adopt['data_objects_copied']==0,'EXPECTED_AND_INPUT_REUSE')
    for c,p in ((compute,'compute'),(compare,'check'),(expected,'expected')):
        require(c['binding']==binding and c['phase']==p and c['outcome']=='COMPLETE','STAGE_COMMIT_IDENTITY')
    require(compute_receipt['exit']==check_receipt['exit']==0 and compute['source_financial_reads']==0,
            'STAGE_NATIVE_AND_FINANCIAL_SOURCE_READ_STATUS')
    require(ready['pass_result']==compare['check_pass'] and terminal['exit']==(0 if ready['pass_result'] else 3),
            'CHECK_OUTCOME_STATUS')
    c_paths=checked_paths(RUN,'compute',compute)
    k_paths=checked_paths(RUN,'check',compare)
    require(expected['reused_from']==str(REAL/'expected'),'FROZEN_EXPECTED_PHASE')
    actual=doc(*c_paths['rows.typed.json'])
    report=doc(*k_paths['report.typed.json'])
    resource_ledger=doc(*c_paths['resources.typed.json'])
    original=doc(REAL/'expected/work_01/rows.typed.json',expected['members']['work_01/rows.typed.json'])
    require(resource_ledger['owned_objects_opened']==539,'OWNED_READSET_CARDINALITY')
    first=doc(CONTROL,'d9dbe9e6f9a32f9a7319d4f3eba1a227558b959cf8249c8d7e1f35eddc383d11')
    old_scope=doc(PRESPEC,'37142d543148ec91f34f563592ede2a6281b8a0b20442e08805ddaf5ecbaf85c')
    expected_keys=[[first['period'],s,n,first['clock']] for s in first['source_ids']
                   for n in sorted(first['output_ids'],key=lambda v:int(v.split(':')[1]))]
    require(hashlib.sha256(canonical(expected_keys)).hexdigest()==old_scope['full_key_sha256'],
            'EXACT_PREDECLARED_FULL_KEY_SHA')
    rows,states=records(actual['rows'],'value_status')
    expect,e_states=records(original,'value_status')
    require(len(rows)==len(actual['rows'])==5190 and rows.keys()==set(map(tuple,expected_keys)),
            'ALL_5190_EXPECTED_KEYS_UNIQUE')
    require(len(expect)==len(original)==48 and expect.keys()==set(map(tuple,old_scope['sample_keys'])),
            'ORIGINAL_48_UNIQUE_SAMPLE_KEYS')
    allowed={'FINITE','HELD','SOURCE_NULL','REJECTED'}
    for k,r in rows.items():
        st=r['value_status']
        amount=rawval(r['raw_value'])
        if st=='FINITE':
            require(isinstance(amount,Decimal) and amount.is_finite(),'FINITE_DECIMAL80_WIRE')
        else:
            require(amount is None,'NONFINITE_RAW_MUST_BE_NULL')
        latest=rawval(r['latest_input_available_at'])
        if isinstance(latest,dict):
            latest=latest['value']
        time=datetime.fromisoformat(latest)
        require(st in allowed and r['origin']=='REAL'
                and (r['base_project_version'],r['unit_basis'])==UNITS[k[1]]
                and r['project_version']==r['base_project_version']+'+'+PROFILE
                and r['context_version']==PROFILE and r['source_version']==SOURCE_VERSION
                and r['actual_available_at'] is r['actual_published_at'] is None
                and time.utcoffset() is not None and time<=datetime.fromisoformat(k[3])
                and 'input_locators' not in r,'FULL_TYPED_IDENTITY_AND_CLOCK')
    locator=read_locator_dictionary(actual)
    diffs=[]
    numeric=0
    scopes=Counter((r['source_id'],r['value_status']) for r in rows.values())
    require({(r['source'],r['state']):r['n'] for r in report['states']}==scopes,'RECONCILE_NATIVE_FULL_STATES')
    for k,exp in expect.items():
        got=rows[k]
        x=(exp['value_status'],exp['reason'])
        y=(got['value_status'],got['reason'])
        if x!=y:
            diffs.append(dict(key=k,expected=x,actual=y,kind='STATUS_OR_REASON'))
        elif x[0]=='FINITE':
            numeric+=1
            if not inspect_numeric(exp,got):
                diffs.append(dict(key=k,kind='NUMERIC'))
    require(len(diffs)==len(report['differences']) and bool(diffs)!=bool(ready['pass_result']),
            'RECONCILE_NATIVE_COMPARISON_OUTCOME')
    measurements=[]
    for line in read(RUN/'compute/attempts/1.log').decode().splitlines():
        if line.startswith('{'):
            r=json.loads(line)
            if 'rss_peak_bytes' in r and 'point' in r:
                measurements.append(r)
    require(measurements and all(not x['violations'] for x in measurements),'MEASURED_RESOURCES_IN_BOUNDS')
    release=dict(pid=os.getpid(),supervisor=terminal,compute_pid=compute_receipt['pid'],native_check_pid=check_receipt['pid'],
                 rows=5190,samples=48,finite_pairs_compared=numeric,strict_sample_states=e_states,
                 states_by_source=[dict(source=k[0],state=k[1],count=n) for k,n in sorted(scopes.items())],
                 check_pass=not diffs,differences=diffs,locator_readback=locator,owned_compute_objects=539,
                 compute_peak_rss_bytes=max(x['rss_peak_bytes'] for x in measurements),
                 compute_min_free_bytes=min(x['free_bytes'] for x in measurements),
                 compute_max_owned_bytes=max(x['owned_bytes'] for x in measurements),
                 pack_resource_points=measurements,
                 source_opens_by_readback=0,effects=False,
                 readback_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                 readback_members={str(p):v for p,v in LEDGER.items()})
    print(canonical(release).decode().strip())


if __name__=='__main__':
    main()
