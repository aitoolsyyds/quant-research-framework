"""Compare accepted B57 committed outputs to a precommitted separate C74 answer."""
import argparse
from collections import Counter
from decimal import Decimal
from fractions import Fraction
import gzip
from hashlib import sha256
from io import BytesIO
import json
from math import isfinite, ulp
from pathlib import Path
import resource
import sys
import os
import time

H=Path(__file__).resolve().parent
B57=H.parent/'B_PRICE265跨日期真实计算试点_v57'
OWN=H/'actual_run1'
KEYS=('source_id','period_id','security_id','component_id')
COMMON=('origin','native_security_id','observation_endpoint','actual_published_at',
        'actual_available_at','availability_model_id','signal_available_at','latest_input_available_at',
        'route_id','project_version','source_version','parameters','scalar_kind')
ULPS={'TALIB::SMA':12,'TALIB::MOM':0,'TALIB::ROC':128,
      'TALIB::EMA':20,'TALIB::RSI':20,'QLIB::KMID':1,'FORMULAIC101:012':0}


def canon(x):
    return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def digest(x):
    return sha256(x).hexdigest()


def leaves(expected, inputs, calendar):
    pid=expected['native_security_id']
    for field,runs in expected['leaves'].items():
        for lo,hi in runs:
            for i in range(max(lo,0),hi+1):
                prefix=inputs.get((pid,i))
                if prefix is None:
                    prefix=f'B54_REAL:ABSENT:{pid}:{calendar[i]["date"]}'
                yield f'{prefix}:{field}'


def numeric(sid,wanted,actual,kind):
    v=wanted['exact']
    if kind=='integer':
        return int(v)==actual and type(actual)is int,None
    ideal=float(Decimal(v) if wanted['type']=='Decimal' else Fraction(v))
    if sid in ULPS:limit=ULPS[sid]*ulp(max(1.,abs(ideal)))
    elif sid=='FORMULAIC101:101':limit=1e-12+1e-12*abs(ideal)  # accepted OHLCV_actual_v1
    elif sid=='QLIB::RANK':limit=1e-14                         # accepted real_rank.py
    elif sid=='QLIB::MA':limit=1e-12+1e-12*abs(ideal)           # accepted close suite contract
    elif sid in ('TALIB::ROCP','TALIB::ROCR','TALIB::ROCR100'):
        limit=1e-12+1e-10*abs(ideal)  # frozen shared-price direct-window test_operators.py
    else:limit=0.
    if type(actual)is not float or not isfinite(actual):
        return False,dict(ideal=ideal,actual=actual,limit=limit)
    err=abs(actual-ideal)
    return err<=limit,dict(ideal=ideal,actual=actual,error=err,limit=limit)


def row_checks(r,e,inputs,cal):
    sid=e['key'][0]
    issues=[]
    for k in COMMON:
        if k not in r or r[k]!=e[k]:issues.append((k,e[k],r.get(k)))
    if r.get('status') not in e['allowed_states']:
        issues.append(('status',e['allowed_states'],r.get('status')))
    if e['early_reason'] and r.get('reason_codes')!=[e['early_reason']]:
        issues.append(('early_reason',[e['early_reason']],r.get('reason_codes')))
    unit=r.get('output_unit',r.get('unit'))
    if unit not in e['units'] and not (e['early_reason'] in ('BEFORE_REGISTERED_SEED','DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX') and unit is None):
        issues.append(('unit',e['units'],unit))
    if e['seed'] and r.get('seed_identity',{}).get('seed_date')!=e['seed']:
        issues.append(('seed_date',e['seed'],r.get('seed_identity',{}).get('seed_date')))
    if e['seed'] and not e['early_reason']:
        want_prefix=max(hi-lo+1 for ranges in e['leaves'].values() for lo,hi in ranges)
        if r.get('prefix_bars')!=want_prefix:
            issues.append(('prefix_bars',want_prefix,r.get('prefix_bars')))
        if r.get('seed_identity',{}).get('policy')!=e['seed_policy']:
            issues.append(('seed_policy',e['seed_policy'],r.get('seed_identity',{}).get('policy')))
    actual=r.get('dependency_locators')
    want=set(leaves(e,inputs,cal))
    if type(actual) is not list:
        issues.append(('dependency_locator_schema','list',type(actual).__name__))
    else:
        got=set(actual)
        if got!=want or len(got)!=len(actual):
            issues.append(('dependency_locators',dict(count=len(want),missing=sorted(want-got)[:4]),
                           dict(count=len(actual),unique=len(got),unexpected=sorted(got-want)[:4])))
    v=r.get('raw')
    typ=float if e['scalar_kind']=='float64' else int
    if r.get('status')=='FINITE':
        if type(v)is not typ or not isfinite(v):issues.append(('raw_kind',typ.__name__,type(v).__name__))
    elif 'raw' not in r or v is not None:
        issues.append(('nonfinite_row_raw',None,v))
    if r.get('score') is not None:issues.append(('unrequested_score',None,r['score']))
    check=None
    if e['raw_expected']:
        ok,check=numeric(sid,e['raw_expected'],v,e['scalar_kind']) if v is not None else (False,None)
        if not ok:issues.append(('literal',e['raw_expected'],check if check is not None else v))
    return issues,check,len(want)


class Reads:
    def __init__(self):
        self.events=[]
        self.seen=set()
        self.total=Counter()
    def buffer(self,p,pin,lane):
        p=p.resolve()
        assert p not in self.seen
        assert p.is_relative_to(OWN) if lane=='expected' else p.is_relative_to(B57)
        budget={'expected':8<<20,'control':64<<20,'producer':24<<20}[lane]
        st=p.stat()
        size=st.st_size
        if type(pin)is dict:
            assert size==pin['bytes'],p
            pin=pin['sha256']
        assert size+self.total[lane]<=budget,p
        b=p.read_bytes()
        got=digest(b)
        self.events.append(dict(path=str(p),lane=lane,bytes=len(b),sha256=got))
        self.seen.add(p);self.total[lane]+=len(b)
        assert got==pin and len(b)==size and p.stat().st_mtime_ns==st.st_mtime_ns,p
        return b


def scan(a):
    start=time.monotonic()
    target=H/a.out
    target.mkdir()
    reads=Reads()
    rc=1
    counts=Counter()
    failures=Counter()
    states=Counter()
    by_period={}
    samples=[]
    maxima={}
    fault=None
    print(f'START compare pid={os.getpid()}',flush=True)
    try:
        c74=H/'expectations_freeze.json'
        tr=c74.read_bytes()
        assert digest(tr)==a.expected_freeze_sha256
        freeze=json.loads(tr)
        counts['expectations_control_bytes']=len(tr)
        own=freeze['expectations']
        scope=json.loads(reads.buffer(OWN/'scope_and_rules.json',own['scope_and_rules.json'],'expected'))
        b=reads.buffer(OWN/'independent_inputs.jsonl.gz',own['independent_inputs.jsonl.gz'],'expected')
        with gzip.GzipFile(fileobj=BytesIO(b)) as stream:
            inputs={(pid,i):r['locator'] for pid,i,r in map(json.loads,stream)}
        assert len(inputs)==35128
        b=reads.buffer(OWN/'expected_keys.jsonl.gz',own['expected_keys.jsonl.gz'],'expected')
        with gzip.GzipFile(fileobj=BytesIO(b)) as stream:
            expected={tuple(r['key']):r for r in map(json.loads,stream)}
        assert len(expected)==5056
        # All independent answers and input locator atoms are recovered before a producer body is opened.
        dm=json.loads(reads.buffer(B57/'delivery_manifest.json',a.producer_manifest_sha256,'control'))
        members={r['relative_path']:r for r in dm['files']}
        root=B57/'computed_pilot_v1'
        rpath='computed_pilot_v1/result_manifest.json'
        producer=json.loads(reads.buffer(B57/rpath,members[rpath],'control'))
        assert producer['origin']=='REAL' and len(producer['parts'])==16 and producer['rows']==5056
        assert producer['formula_calls']==14 and producer['source_count']==265
        assert producer['scope_keys_sha256']==digest(canon(sorted([list(k) for k in expected])))
        assert {(f'{i}_{d}.jsonl.gz') for _,d,s,_ in expected for i in [s.split(':')[1]]}=={p['path'] for p in producer['parts']}
        with (target/'differences.jsonl').open('x',encoding='utf-8') as output:
            seen=set()
            for p in producer['parts']:
                name=p['path']
                assert Path(name).name==name
                cp='computed_pilot_v1/'+name.removesuffix('.jsonl.gz')+'.commit.json'
                assert json.loads(reads.buffer(B57/cp,members[cp],'control'))==p
                pin=members['computed_pilot_v1/'+name]
                assert (p['compressed_bytes'],p['compressed_sha256'])==(pin['bytes'],pin['sha256'])
                buf=reads.buffer(root/name,pin,'producer')
                plain=sha256(); pn=0; rowkeys=[]
                pcounts=Counter(); actual_locs=0; certs=0; preseeds=0
                with gzip.GzipFile(fileobj=BytesIO(buf)) as lines:
                    while line:=lines.readline(8<<20):
                        pn+=len(line)
                        assert line.endswith(b'\n') and pn<=p['plain_bytes'] and pn<=128<<20
                        plain.update(line)
                        r=json.loads(line)
                        k=tuple(r[v] for v in KEYS)
                        assert k not in seen and k in expected and r['native_security_id']==p['native_id'] and r['period_id']==p['period_id']
                        rowkeys.append(k);seen.add(k)
                        e=expected[k]
                        issues,num,nleaves=row_checks(r,e,inputs,scope['calendar'])
                        counts['keys']+=1;counts['independent_locator_occurrences']+=nleaves
                        counts['exact_state_expectations']+=len(e['allowed_states'])==1
                        counts['literal_comparisons']+=bool(e['raw_expected'])
                        counts['literal_matches']+=bool(e['raw_expected']) and not any(x[0]=='literal' for x in issues)
                        actual_locs+=len(r.get('dependency_locators',()))
                        certs+=r.get('certificate') is not None
                        preseeds+=r.get('reason_codes')==['BEFORE_REGISTERED_SEED']
                        pcounts[r['status']]+=1;states[r['status']]+=1
                        by_period.setdefault(r['period_id'],Counter())[r['status']]+=1
                        if num is not None and 'error' in num:
                            maxima[k[0]]=max(maxima.get(k[0],0.),num['error'])
                        if issues:
                            failures.update(x[0] for x in issues)
                            item=dict(key=k,issues=issues)
                            if len(samples)<20:samples.append(item)
                            detail=canon(item).decode()+'\n'
                            assert output.tell()+len(detail.encode())<16<<20
                            output.write(detail)
                assert len(rowkeys)==316==p['rows'] and pcounts==p['states']
                assert (actual_locs,certs,preseeds)==(p['locator_refs'],p['certified_payloads'],p['early_registered_seed_null'])
                counts['actual_locator_occurrences']+=actual_locs
                assert pn==p['plain_bytes'] and plain.hexdigest()==p['plain_sha256'] and digest(canon(rowkeys))==p['key_sha256']
                counts['producer_uncompressed_bytes']+=pn
        assert counts['keys']==len(expected)==5056 and seen==expected.keys() and states==producer['states']
        rc=2 if failures else 0
    except BaseException as ex:
        fault=dict(type=type(ex).__name__,reason=str(ex))
        raise
    finally:
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss=rss if sys.platform=='darwin' else rss*1024
        if rss>2<<30:rc=2
        result=dict(pid=os.getpid(),exit_code=rc,seconds=time.monotonic()-start,rss_bytes=rss,
                    counts=dict(counts),discrepancies=dict(failures),states=dict(states),by_period=by_period,
                    literal_max_abs_error=maxima,samples=samples,read_bytes=dict(reads.total),reads=reads.events,
                    fault=fault,original_inputs_opened=0,older_result_opens=0,math_kernel_calls=0)
        (target/'result.json').write_bytes(canon(result))
        print(json.dumps({k:result[k] for k in ('pid','exit_code','counts','discrepancies','rss_bytes')},ensure_ascii=False),flush=True)
    return rc


def selftest():
    e=dict(zip(COMMON,('REAL',8,'2022-01-04',None,None,'m','2022-01-05','2022-01-05',
                       'r','p','v',{'n':2},'float64')))
    e.update(key=['TALIB::MOM','2022-01-04','SHARADAR:8','out'],allowed_states=['FINITE'],
             early_reason=None,units=['price'],seed=None,leaves={'close':[[-2,0],[2,2]]},
             raw_expected={'type':'Fraction','exact':'1/4'})
    c=[{'date':f'2022-01-0{i}'} for i in (2,3,4)]
    i={(8,2):'B54_REAL:P:4:2:52'}
    r={k:e[k] for k in COMMON}
    r.update(status='FINITE',score=None,raw=.25,unit='price',
             dependency_locators=['B54_REAL:P:4:2:52:close','B54_REAL:ABSENT:8:2022-01-02:close'])
    assert row_checks(r,e,i,c)[0]==[]
    assert row_checks(dict(r,dependency_locators=r['dependency_locators']*2),e,i,c)[0][0][0]=='dependency_locators'
    assert [x[0] for x in row_checks(dict(r,status='SOURCE_NULL',raw=None),e,i,c)[0]]==['status','literal']
    assert row_checks(dict(r,parameters={'n':3}),e,i,c)[0][0][0]=='parameters'
    assert row_checks(dict(r,latest_input_available_at=None),e,i,c)[0][0][0]=='latest_input_available_at'
    assert [x[0] for x in row_checks(dict(r,raw=0),e,i,c)[0]]==['raw_kind','literal']
    assert numeric('candle',{'type':'int','exact':'0'},0,'integer')[0]
    print(f'PASS 7 public checks pid={os.getpid()}',flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--selftest',action='store_true')
    p.add_argument('--producer-manifest-sha256')
    p.add_argument('--expected-freeze-sha256')
    p.add_argument('--out')
    args=p.parse_args()
    if args.selftest:
        selftest()
    else:
        assert args.out and args.out.startswith('compare_run') and Path(args.out).name==args.out
        assert len(args.producer_manifest_sha256 or '')==len(args.expected_freeze_sha256 or '')==64
        sys.exit(scan(args))
