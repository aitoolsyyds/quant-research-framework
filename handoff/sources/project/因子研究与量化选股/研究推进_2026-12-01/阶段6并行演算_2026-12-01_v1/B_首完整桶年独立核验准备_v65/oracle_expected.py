"""Bound C76's independent numerical cores to the verified B65 sample only."""
from collections import Counter, defaultdict
from decimal import Decimal as D, localcontext
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import ast
import csv
import gzip
import io
import json
import math
import os
import re
import resource
import shutil
import struct
import sys
import time
import traceback
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from freeze_scope import H,N,C76,PINS,wire,pin
from input_qa import CTX,MIB,MASKS,PRICE,SAMPLE_SHA,bounded_output,require

A65=N/'A_B53首批61独立验收_v65'
B41=N/'B_MONTH56输出说明修正_v41'
C37=N/'C_参考日期RF五项共享上下文_v37'
B47=N/'B_月度47项独立审查_v1'
BHL=N/'B_市场量价四项独立审查_v1'
OUT=H/'expected_v1'
OUT_BYTES=64*MIB


class Reader:
    def __init__(self):
        self.reads={}
        self.sums=Counter()
    def get(self,path,expected,lane='control'):
        p=Path(path)
        require(p not in self.reads and p.is_file() and p.resolve()==p,'PINNED_READ_ONCE')
        require('dependency_windows' not in p.name and
                ((lane=='control' and p.suffix in {'.json','.py'}) or (lane=='own_checkpoint' and p.is_relative_to(CTX))),
                'ONLY_INDEPENDENT_PUBLIC_CONTROL_OR_OWN_CHECKPOINT')
        n=p.stat().st_size
        b=p.read_bytes()
        record=pin(p,b)
        self.reads[p]=dict(record,lane=lane)
        self.sums[lane]+=len(b)
        require(len(b)==n and record['sha256']==(expected if isinstance(expected,str) else expected['sha256'])
                and (isinstance(expected,str) or len(b)==expected['bytes']) and self.sums[lane]<=(16 if lane=='own_checkpoint' else 64)*MIB,
                'BODY_PIN_OR_BUDGET')
        return b


def read_planned_c76(reader, code_name):
    m=json.loads(reader.get(C76/'delivery_manifest.json',PINS[C76]))
    refs=m['files'] if 'files' in m else m['members']
    if isinstance(refs,dict):
        refs=refs.values()
    ref=next(r for r in refs if (r.get('relative_path') or Path(r['path']).name)==code_name)
    return reader.get(C76/code_name,ref)


def pure_scope(reader):
    """Lift only already accepted definitions. Never load C76 calc/main."""
    source=read_planned_c76(reader,'freeze_expectations.py')
    nodes=ast.parse(source).body
    bindings=dict(globals(),UNITS=PRICE[:-1],COLS=PRICE[:-1],MASK={f:MASKS[f] for f in PRICE[:-1]},canon=wire)
    constants={'CONTRACTS','REPRESENTATIVES'}
    selected={'functions','bootstrap','Limited','Trace','adapt_scope'}
    good=[]
    for n in nodes:
        if isinstance(n,(ast.FunctionDef,ast.ClassDef)) and n.name in selected:
            good.append(n)
        elif isinstance(n,ast.Assign) and len(n.targets)==1 and getattr(n.targets[0],'id','') in constants:
            good.append(n)
    require(len(good)==7,'FROZEN_C76_PUBLIC_DEFINITION_SET')
    exec(compile(ast.Module(good,type_ignores=[]),str(C76/'freeze_expectations.py')+':public-core','exec'),bindings)
    oracle,prepare,contracts,oracles=bindings['bootstrap'](reader.get)
    return oracle,prepare,contracts,oracles,bindings


def parse_targets():
    doc=json.loads((H/'prespecified_sample1464.json').read_bytes())
    keys=set(map(tuple,doc['keys']))
    require(len(keys)==1464 and sha256(wire(doc['keys'])).hexdigest()==SAMPLE_SHA,'EXACT_FROZEN_ORACLE_KEYS')
    groups=defaultdict(list)
    for p,x in doc['picks'].items():
        for n in (x['control']['native'],x['stress']['native']):
            groups[n].append(dict(period_id=p,observation_endpoint=x['observation_endpoint'],score_at=x['score_at']))
    require(sum(map(len,groups.values()))==24,'EXACT_FROZEN_24_ID_PERIODS')
    return groups,keys


def sample_rows(reader,receipt,cal):
    table=pq.ParquetFile(pa.BufferReader(reader.get(Path(receipt['sample']['path']),receipt['sample'],'own_checkpoint'))).read(use_threads=False)
    require(len(table)==receipt['prepared_sample_rows'] and table.nbytes<16*MIB,'OWN_SAMPLE_CHECKPOINT_SHAPE')
    rows=defaultdict(dict)
    for batch in table.to_batches(max_chunksize=4096):
        for r in batch.to_pylist():
            n=r['native_security_id']
            d=r['date'].isoformat()
            require(d not in rows[n] and r['assumed_available_at']==cal[1][d]
                    and r['source_namespace_id']==1,'EXACT_SAMPLE_LOCATOR_AND_CLOCK')
            rows[n][d]=dict(namespace=r['source_namespace_id'],carrier=r['carrier_physical_ordinal'],
                clock=r['assumed_available_at'],mask=r['field_issue_mask'],**{f:r[f] for f in PRICE[:-1]})
    return rows,table.nbytes


def references(reader, receipt, parsers):
    refs={k:reader.get(v['path'],v,'own_checkpoint') for k,v in receipt['public_reference_checkpoints'].items()}
    require(len(refs)==3 and sum(map(len,refs.values()))==301548,'EXACT_THREE_PUBLIC_REFS')
    day=parsers['parse_ff'](next(v for k,v in refs.items() if '_daily_' in k),'daily')
    rf=parsers['parse_ff'](next(v for k,v in refs.items() if '_daily_' not in k and k.endswith('.zip')),'monthly')
    cal,dates=parsers['parse_calendar'](next(v for k,v in refs.items() if k.endswith('.gz')),'1997-12-31','2010-12-31')
    return (day,rf),cal,dates


def compute(reader):
    oracle,parsers,contracts,oracles,module=pure_scope(reader)
    per_native,wanted=parse_targets()
    receipt=json.loads((CTX/'input_receipt.json').read_bytes())
    require(receipt['status']=='PASS_INPUT_ONLY' and receipt['input_decoded_arrow_bytes']==119424454
            and receipt['raw_source_body_opens']==0,'INDEPENDENT_INPUT_PASS')
    require(set(contracts)=={k[2] for k in wanted},'C76_EXACT_61_FORMULA_BINDINGS')
    archives,cal,dates=references(reader,receipt,parsers)
    rows,arrow=sample_rows(reader,receipt,cal)
    require(set(rows)==set(per_native),'NO_ORACLE_NATIVE_ADDITION')
    state,reasons,scope_vals=Counter(),Counter(),Counter()
    representative=module['REPRESENTATIVES']
    seen=set()
    first_bad={}
    month_prefix={}
    expr=OUT/'expected_rows.jsonl.gz'
    trace_path=OUT/'dependency_nodes.jsonl.gz'
    other=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    require(shutil.disk_usage(H).free >= 8*1024**3+64*MIB,'ORACLE_DISK_RESERVE')
    with expr.open('xb') as ew, trace_path.open('xb') as lw:
        group=module['Limited']
        with gzip.GzipFile(filename='',fileobj=group(ew,lambda:other+lw.tell(),OUT_BYTES-MIB),mode='wb',mtime=0) as ef, \
             gzip.GzipFile(filename='',fileobj=group(lw,lambda:other+ew.tell(),OUT_BYTES-MIB),mode='wb',mtime=0) as lf:
            trace=module['Trace'](lf)
            adapted=module['adapt_scope'](oracle,trace,first_bad,month_prefix)
            for n in sorted(per_native):
                seq=rows.pop(n)
                schedule=sorted(per_native[n],key=lambda q:q['period_id'])
                needed_months={oracle.month(t['observation_endpoint']) for t in schedule}
                valid_hl=[]
                for d,r in sorted(seq.items()):
                    operand=('high','low','close','volume')
                    if not all(r[f] is not None and not r['mask']&MASKS[f] and math.isfinite(r[f]) and
                               (r[f]>=0 if f=='volume' else r[f]>0) for f in operand):
                        first_bad[n]=d
                        break
                    valid_hl.append(dict(session_date=d,**{f:r[f] for f in operand}))
                cached=defaultdict(list)
                for r in oracles['independent_hl'](valid_hl):
                    m=oracle.month(r['date'])
                    if m in needed_months:
                        cached[m].append(r)
                month_prefix[n]=cached
                for t in schedule:
                    require(cal[2][oracle.month(t['observation_endpoint'])]==t['observation_endpoint'],
                            'EXACT_PUBLIC_MONTH_ENDPOINT')
                    view=adapted(n,cal,dates,seq,archives,t,oracles,contracts)
                    for source in sorted(contracts):
                        r=view.calculate(source)
                        key=tuple(r['key'])
                        require(key in wanted and key not in seen,'EXACT_REQUESTED_ORACLE_KEY')
                        seen.add(key)
                        state[r['state']]+=1
                        reasons[str(r['reason'])]+=1
                        scope_vals['literal_representative' if source in representative else 'pinned_independent_kernel']+=1
                        ef.write(wire(r)+b'\n')
                del month_prefix[n]
                print(f'Independent native={n} periods={len(schedule)} keys={len(seen)}',flush=True)
            require(seen==wanted,'COMPLETE_FROZEN_ORACLE_SAMPLE')
    return dict(keys=len(seen),states=dict(state),reasons=dict(reasons),arithmetic_lanes=dict(scope_vals),
                nodes=len(trace.seen),node_leaf_occurrences=trace.leaves,
                artifacts=[pin(f,f.read_bytes()) for f in (expr,trace_path)],checkpoint_arrow_bytes=arrow,
                sample_key_sha256=SAMPLE_SHA,tolerance={'abs':1e-12,'rel':1e-10},
                source_contracts=contracts,reused_formula_sources=sorted(contracts),raw_formula_algorithm_rewritten=False)


def main():
    require('--compute-expected' in sys.argv,'EXPLICIT_INDEPENDENT_EXPECTATION_MODE')
    OUT.mkdir()
    read=Reader()
    out={}
    start=time.monotonic()
    print(f'B65 independent oracle PID={os.getpid()}',flush=True)
    try:
        pa.set_cpu_count(2)
        pa.set_io_thread_count(2)
        out.update(compute(read))
        out['status']='EXPECTED_RUN_COMPLETE_PENDING_LOCAL_READBACK'
    except BaseException:
        out.update(status='FAIL',error=traceback.format_exc())
        raise
    finally:
        out.update(pid=os.getpid(),elapsed=time.monotonic()-start,reads=list(read.reads.values()),bytes=dict(read.sums),
                   rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                   A73_cache_reopens=0,A73_producer_result_opens=0,old_A70_output_opens=0,efficacy_runs=0,
                   raw_quote_source_body_opens=0)
        bounded_output(OUT/'oracle_receipt.json',wire(out)+b'\n')


if __name__=='__main__':
    main()
