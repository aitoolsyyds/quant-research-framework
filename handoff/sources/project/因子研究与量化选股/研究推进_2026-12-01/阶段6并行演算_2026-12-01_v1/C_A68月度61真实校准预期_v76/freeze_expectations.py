"""C76 independent expected values and lossless dependency sets over verified inputs."""
import ast
from collections import Counter, defaultdict
import csv
from decimal import Decimal as D, localcontext
from fractions import Fraction as F
import gzip
from hashlib import sha256
import io
import json
import math
import os
from pathlib import Path
import re
import resource
import struct
import sys
import time
import traceback
from types import ModuleType
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from input_qa import H,N,A,C,A_SHA,C_SHA,Reader,COLS,MASK,MIB,canon,pin,save,stamp

A65=N/'A_B53首批61独立验收_v65'
B41=N/'B_MONTH56输出说明修正_v41'
C37=N/'C_参考日期RF五项共享上下文_v37'
B47=N/'B_月度47项独立审查_v1'
BHL=N/'B_市场量价四项独立审查_v1'
CONTRACTS={
 A65:'460282074b0d98946c5967f870273f2ed86a6237a85a55a612c7c58604af0331',
 B41:'1a8817fd763a1d6bd612364cc73bff08d3e7ff0969ffe53a5202be0e7759a74c',
 C37:'0c5293afee4c4d9de07fe8a6e66f94d29cf1664de84bc29efabf0bfff21c8d85',
 B47:'4f1c489a3cb7451d79511c246a2332b26173b0c481b520104efe275670438b2f',
 BHL:'2a26fcfa52406ed7c4b90d06d9e58c4bc5e3b13a3768e0acb799394925c62c4a'}
UNITS=('high','low','close','closeadj','closeunadj','volume')
REPRESENTATIVES={
 'OSAP:2026.10:High52','OSAP:2026.10:Price','JKP153:prc','OSAP:2026.10:MaxRet',
 'OSAP:2026.10:ReturnSkew','OSAP:2026.10:VolumeTrend','JKP153:ret_3_1',
 'JKP153:prc_highprc_252d','JKP153:rmax1_21d','JKP153:rmax5_21d',
 'JKP153:rmax5_rvol_21d','JKP153:ami_126d'}
STATS={}


class ExpectReader(Reader):
    def buffer(self,p,expected,lane='control'):
        p=Path(p)
        if p.is_relative_to(A) or p.is_relative_to(C):
            if p.is_relative_to(A):
                assert p.name=='delivery_manifest.json' or p.parent.name=='public_reference'
            return super().buffer(p,expected,lane)
        assert p.is_relative_to(H) or p.parent in CONTRACTS or (
            p.parent==N/'C_REAL月窗与市场56共享接入_v45' and p.name=='plan.json')
        assert p not in self.led
        sz=p.stat().st_size
        limit=128*MIB if lane=='owned_cache' else 32*MIB
        assert self.byte[lane]+sz<=limit
        b=p.read_bytes()
        q=pin(p,b)
        assert len(b)==sz and (q['sha256']==expected if isinstance(expected,str) else
            q['bytes']==expected['bytes'] and q['sha256']==expected['sha256'])
        self.led[p]=dict(q,lane=lane,opens=1)
        self.byte[lane]+=len(b)
        return b


def functions(body,names,bindings):
    nodes=[n for n in ast.parse(body).body if isinstance(n,ast.FunctionDef) and n.name in names]
    assert {n.name for n in nodes}==set(names)
    env=dict(bindings)
    exec(compile(ast.Module(body=nodes,type_ignores=[]),'<pinned-independent-functions>','exec'),env)
    return {name:env[name] for name in names}


def bootstrap(read):
    by={}
    for folder,sh in CONTRACTS.items():
        index=json.loads(read(folder/'delivery_manifest.json',sh))['files']
        by[folder]=index if isinstance(index,dict) else {r.get('relative_path') or str(Path(r['path']).relative_to(folder)):r for r in index}
    def b(root,name):
        return read(root/name,by[root][name])
    oracle=ModuleType('_c76_prior_independent_math')
    ob=b(A65,'oracle.py')
    exec(compile(ob,str(A65/'oracle.py'),'exec'),vars(oracle))
    prepare=functions(b(A65,'prepare_expected.py'),('parse_ff','parse_calendar','make_contracts'),
        dict(csv=csv,io=io,zipfile=zipfile,re=re,gzip=gzip,stamp=oracle.stamp,month=oracle.month,
             MASK=oracle.MASK,FIELDS=oracle.FIELDS,RF_UNITS=oracle.RF_UNITS))
    passed=json.loads(b(B41,'metadata_mapping.json'))
    plan=next(r for r in passed['approved_evidence'] if Path(r['path'])==N/'C_REAL月窗与市场56共享接入_v45/plan.json')
    contracts=prepare['make_contracts'](passed,json.loads(b(C37,'five_specs.json')),json.loads(read(plan['path'],plan)))
    oracles=functions(b(B47,'recompute.py'),('jkp_spec','jkp_answer','osap_spec','osap_answer'),dict(F=F,re=re))
    oracles.update(functions(b(BHL,'recompute.py'),('dec','independent_hl'),dict(F=F,D=D,localcontext=localcontext,math=math)))
    assert tuple(oracle.FIELDS)==COLS and MASK==oracle.MASK
    assert oracles['jkp_spec']('JKP153:ret_3_1')['minimum_count']==4
    assert len(oracles['osap_spec']('OSAP:2026.10:MomSeason16YrPlus')['lags'])==5
    return oracle,prepare,contracts,oracles


class Limited:
    def __init__(self,stream,other_output,limit):
        self.stream=stream
        self.other=other_output
        self.limit=limit
    def write(self,b):
        assert self.stream.tell()+len(b)+self.other() <= self.limit,'OUTPUT_BUDGET'
        return self.stream.write(b)
    def flush(self):
        return self.stream.flush()


class Trace:
    """Store exact dependency sets once. No hash-only evidence."""
    def __init__(self,stream):
        self.stream=stream
        self.seen=set()
        self.leaves=0
    def node(self,locators):
        locators=sorted(set(locators))
        atoms=[]
        literal=[]
        for loc in locators:
            if loc.startswith('Q:'):
                _,ns,car,f=loc.split(':')
                atoms.append(((int(ns)-1)*(1<<40)+int(car))*8+UNITS.index(f))
            else:literal.append(loc)
        hr=sha256(canon(locators)).hexdigest()
        if hr not in self.seen:
            self.seen.add(hr)
            self.leaves+=len(locators)
            self.stream.write(canon([hr,sorted(atoms),literal])+b'\n')
        return dict(sha256=hr,count=len(locators))


def adapt_scope(oracle,trace,first_bad, max_prefixes):
    class Scope(oracle.Scope):
        def locator(self,d,field):
            r=self.rows.get(d)
            return f'Q:{r["namespace"]}:{r["carrier"]}:{field}' if r else f'ABSENT:{self.pid}:{d}:{field}'

        def finish(self,source,value,status,reason,direct,dates,grouped=None,reference_clocks=(),details=None):
            direct=set(direct)
            grouped=grouped or {}
            dates=set(dates)
            # A successfully accepted A68 input set proved non-null model clocks
            # on every observed row. Missing-grid atoms keep their own model dates.
            assert all(d<=self.end and (d not in self.rows or self.rows[d]['clock'] is not None) for d in dates)
            latest=max([self.clock(d) for d in dates]+list(reference_clocks),default=None)
            if latest is not None and latest>self.signal:
                status,reason,value,latest='HELD','FUTURE_REQUIRED_DEPENDENCY',None,None
            spec=self.contracts[source]
            r=None if value is None else float(value)
            assert (r is None)==(status!='FINITE') and (r is None or math.isfinite(r))
            if isinstance(value,F) and max(value.numerator.bit_length(),value.denominator.bit_length())>4096:
                exact=dict(numerator_hex=hex(value.numerator),denominator_hex=hex(value.denominator)) if source in REPRESENTATIVES else None
            elif isinstance(value,(F,D)):
                exact=str(value)
                if len(exact)>300 and source not in REPRESENTATIVES:exact=None
            else:exact=None
            # Expanded leaves are the direct atoms excluding named derived returns,
            # plus the exact leaves of each return group. This lossless graph
            # avoids saving a high/low prefix three times for its three formulas.
            return dict(key=[self.period,self.pid,source,'raw'],origin='REAL',observation_endpoint=self.end,
                        raw_value=r,raw_float64_bits=None if r is None else struct.pack('>d',r).hex(),
                        raw_exact=exact,raw_kind='float64',state=status,reason=reason,
                        source_version=spec['source_version'],project_version=spec['project_version'],
                        parameters=spec['parameters'],unit_basis=spec['unit'],input_fields=spec['input_fields'],
                        actual_published_at=None,actual_available_at=None,actual_qualification_published_at=None,
                        signal_available_at=self.signal.isoformat(),qualification_model_at=self.signal.isoformat(),
                        latest_input_available_at=latest.isoformat() if latest else None,conditional_qualification=True,
                        direct_node=trace.node(direct),
                        month_nodes={loc:trace.node(locs) for loc,locs in sorted(grouped.items())},
                        details=details or {},arithmetic_origin=('INDEPENDENT_CORE_WITH_EXPLICIT_REPRESENTATIVE_AUDIT'
                        if source in REPRESENTATIVES else 'REUSED_PREVIOUSLY_INDEPENDENT_PINNED_A65_ORACLE'))

        def hl(self,source):
            # Repair recursion is causal. Evaluate the independently pinned
            # scalar operator once per class on the valid supplied prefix, then
            # index outputs by date. A bad row holds every prefix that includes it.
            if self.cs_cache is None:
                bad=self.pid in first_bad and first_bad[self.pid]<=self.end
                daily=[] if bad else max_prefixes[self.pid].get(self.target,[])
                self.cs_cache=bad,[r['spread'] for r in daily if r['spread'] is not None],[
                    r['sigma'] for r in daily if r['sigma'] is not None]
            return super().hl(source)
    return Scope


def calc(read,oracle,prepare,contracts,oracles,receipt):
    a=json.loads(read(A/'delivery_manifest.json',A_SHA))['files']
    pp={r['relative_path']:r for r in a}
    refs={}
    for rel,p in pp.items():
        if rel.startswith('materialized_v1/public_reference/'):
            refs[Path(rel).name]=read(A/rel,p,'public_reference')
    assert len(refs)==3 and sum(map(len,refs.values()))==301548
    daily=prepare['parse_ff'](next(v for k,v in refs.items() if '_daily_' in k),'daily')
    rf=prepare['parse_ff'](next(v for k,v in refs.items() if '_daily_' not in k and k.endswith('.zip')),'monthly')
    calendar,dates=prepare['parse_calendar'](next(v for k,v in refs.items() if k.endswith('.gz')),'1997-12-31','2025-12-31')
    targets=json.loads(read(H/'targets_owned.json',receipt['targets']))
    c=json.loads(read(C/'delivery_manifest.json',C_SHA))
    cpin={r['relative_path']:r for r in c['members']}
    frozen=json.loads(read(C/'expected_keys.json',cpin['expected_keys.json']))
    wanted={tuple(x) for x in frozen}
    assert len(wanted)==16287 and set(targets['source_ids'])==set(contracts)
    b=read(H/'verified_observations.parquet',receipt['owned_cache'],'owned_cache')
    table=pq.ParquetFile(pa.BufferReader(b)).read(columns=['native_security_id','date','source_namespace_id',
        'carrier_physical_ordinal','assumed_available_at','field_issue_mask',*COLS],use_threads=False)
    STATS['owned_arrow_bytes']=table.nbytes
    prior_h=H/'expect_value_attempt2'
    prior=json.loads((prior_h/'expectations_receipt.json').read_bytes())
    assert prior['exit_code']==2 and '4300 digits' in prior['failure']
    STATS['phase_cap_total_cache_plus_decode']=table.nbytes+receipt['arrow']+len(b)+receipt['bytes_by_lane']['cache']+301548+prior['stats']['owned_arrow_bytes']+prior['read_bytes']['owned_cache']+prior['read_bytes']['public_reference']
    assert len(table)==260754 and STATS['phase_cap_total_cache_plus_decode']<=128*MIB
    rows=defaultdict(dict)
    for batch in table.to_batches(max_chunksize=4096):
        for r in batch.to_pylist():
            n=r['native_security_id'];d=r['date'].isoformat()
            assert d not in rows[n] and r['assumed_available_at']==calendar[1][d] and r['field_issue_mask'] is not None
            rows[n][d]=dict(namespace=r['source_namespace_id'],carrier=r['carrier_physical_ordinal'],
                clock=r['assumed_available_at'],mask=r['field_issue_mask'],**{f:r[f] for f in COLS})
    del table,b
    assert len(rows)==90
    per_native=defaultdict(list)
    for t in targets['targets']:
        assert calendar[2][oracle.month(t['observation_end'])]==t['observation_end']
        t2=dict(observation_endpoint=t['observation_end'],score_at=t['score_at'],period_id=t['period_id'])
        per_native[t['native_security_id']].append(t2)

    expected_file=H/'expected_rows.jsonl.gz'
    trace_file=H/'dependency_nodes.jsonl.gz'
    other=sum(x.stat().st_size for x in H.rglob('*') if x.is_file())
    seen=set();states=Counter();branches=Counter();finite_by_source=Counter()
    previous_nodes=set()
    previous_leaf_count=0
    prior_assets={}
    for path in (prior_h/'dependency_nodes.jsonl.gz',prior_h/'expected_rows.jsonl.gz'):
        data=path.read_bytes()
        prior_assets[str(path.relative_to(H))]=pin(path,data)
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as fin:
            for line in fin:
                item=json.loads(line)
                if path.name=='dependency_nodes.jsonl.gz':
                    hr,atoms,literals=item
                    ids=[]
                    for code in atoms:
                        base,field=divmod(code,8)
                        ns,ordinal=divmod(base,1<<40)
                        ids.append(f'Q:{ns+1}:{ordinal}:{UNITS[field]}')
                    assert hr==sha256(canon(sorted(ids+literals))).hexdigest() and hr not in previous_nodes
                    previous_nodes.add(hr)
                    previous_leaf_count+=len(ids)+len(literals)
                else:
                    k=tuple(item['key'])
                    assert k in wanted and k not in seen
                    assert item['direct_node']['sha256'] in previous_nodes
                    assert all(v['sha256'] in previous_nodes for v in item['month_nodes'].values())
                    seen.add(k)
                    states[item['state']]+=1
                    branches[str(item['reason'])]+=1
                    if item['state']=='FINITE':finite_by_source[k[2]]+=1
    assert len(seen)==3797 and len(previous_nodes)==5011
    STATS['resumed_already_computed_keys']=len(seen)
    STATS['prior_attempt_owned_output_read_bytes']=sum(x['bytes'] for x in prior_assets.values())
    with expected_file.open('xb') as we, trace_file.open('xb') as wt:
        with gzip.GzipFile(filename='',fileobj=Limited(we,lambda:other+wt.tell(),31*MIB),mode='wb',mtime=0,compresslevel=5) as ge, \
             gzip.GzipFile(filename='',fileobj=Limited(wt,lambda:other+we.tell(),31*MIB),mode='wb',mtime=0,compresslevel=5) as gt:
            trace=Trace(gt)
            trace.seen.update(previous_nodes)
            trace.leaves=previous_leaf_count
            first_bad={}
            max_prefixes={}
            cls=adapt_scope(oracle,trace,first_bad,max_prefixes)
            for n in sorted(per_native):
                seq=rows.pop(n)
                if all((t['period_id'],n,sid,'raw') in seen for t in per_native[n] for sid in contracts):
                    continue
                needed_months={oracle.month(t['observation_endpoint']) for t in per_native[n]}
                valid_hl=[]
                for d,r in sorted(seq.items()):
                    if not all(r[f] is not None and not r['mask']&MASK[f] and math.isfinite(r[f]) and
                               (r[f]>=0 if f=='volume' else r[f]>0) for f in ('high','low','close','volume')):
                        first_bad[n]=d
                        break
                    valid_hl.append(dict(session_date=d,**{f:r[f] for f in ('high','low','close','volume')}))
                ret=defaultdict(list)
                for row in oracles['independent_hl'](valid_hl):
                    m=oracle.month(row['date'])
                    if m in needed_months:ret[m].append(row)
                max_prefixes[n]=ret
                for t in sorted(per_native[n],key=lambda q:q['period_id']):
                    view=cls(n,calendar,dates,seq,(daily,rf),t,oracles,contracts)
                    for source in sorted(contracts):
                        if (t['period_id'],n,source,'raw') in seen:continue
                        r=view.calculate(source)
                        k=tuple(r['key'])
                        assert k in wanted and k not in seen
                        seen.add(k)
                        states[r['state']]+=1
                        branches[str(r['reason'])]+=1
                        if r['state']=='FINITE':finite_by_source[source]+=1
                        ge.write(canon(r)+b'\n')
                print(f'EXPECTED native={n} securities_periods={len(per_native[n])} keys={len(seen)}',flush=True)
                del max_prefixes[n]
                usage=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                assert usage<=1<<30
            assert wanted==seen
    digests=dict(prior_assets)
    for p in (expected_file,trace_file):
        with p.open('rb') as stream:
            digests[p.name]=dict(path=str(p),bytes=p.stat().st_size,sha256=__import__('hashlib').file_digest(stream,'sha256').hexdigest())
    return dict(keys=len(seen),states=states,reasons=branches,finite_by_source=finite_by_source,
                representative_ids=sorted(REPRESENTATIVES),representative_keys=sum(k[2] in REPRESENTATIVES for k in seen),
                remaining_math_case_keys=sum(k[2] not in REPRESENTATIVES for k in seen),digests=digests,
                nodes=len(trace.seen),unique_node_leaves=trace.leaves,
                locator_wire='P atoms code=((namespace-1)*2^40+carrier physical ordinal)*8+field index; owned verified cache resolves carrier and original RG/offset/ordinal. Preserve literal paths and per-row crosslinks. Set scope matches legacy math dependency collection.',
                field_axis=list(UNITS),fixed_tolerance=dict(abs=1e-12,rel=1e-10),A69_bodies=0)


if __name__=='__main__':
    start=time.monotonic();rc=2;result={}
    print(f'START C76 expected pid={os.getpid()}',flush=True)
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    rd=ExpectReader()
    try:
        q=(H/'input_receipt.json').read_bytes()
        receipt=json.loads(q)
        assert receipt['exit_code']==0 and receipt['rows']==260754 and receipt['clock_counts']=={'assumed_nonnull':260754}
        oracle,prepare,contracts,oracles=bootstrap(rd.buffer)
        result=calc(rd.buffer,oracle,prepare,contracts,oracles,receipt)
        rc=0
    except Exception:
        result['failure']=traceback.format_exc()
        print(result['failure'],flush=True)
    finally:
        result.update(pid=os.getpid(),exit_code=rc,elapsed=time.monotonic()-start,
          peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,reads=list(rd.led.values()),
          read_bytes=rd.byte,stats=STATS,A68_price_part_reopens=0,original_source_open=0,effect_runs=0)
        save('expectations_receipt.json',result)
        print(f'END C76 expected pid={os.getpid()} exit={rc} keys={result.get("keys")}',flush=True)
    sys.exit(rc)
