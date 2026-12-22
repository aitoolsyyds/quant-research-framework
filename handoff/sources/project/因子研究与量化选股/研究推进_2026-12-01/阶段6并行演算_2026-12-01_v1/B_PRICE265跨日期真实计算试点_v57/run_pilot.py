"""Compute only the adopted B56 PRICE265 four-anchor real pilot."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from types import ModuleType
from zoneinfo import ZoneInfo
import gzip
import json
import math
import os
import resource
import shutil
import sys
from time import monotonic
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
CTL=BOARD/'中控/新中控接手_2026-12-01'
B51=N/'B_首批61真实行情输入物化_v51'
B52=N/'B_正式供给采用与参考准备_v52'
B54=N/'B_PRICE265原生供给与open读集_v54'
B55=N/'B_PRICE265_open窄表正式恢复_v55_2'
B56=N/'B_PRICE265真实拼接修复_v56'
A62=N/'A_PRICE265跨日期人工供给_v62'
MIB=2**20
CAP=dict(control=64*MIB,cache=32*MIB,open=8*MIB,reference=8*MIB,rss=2048*MIB,
         output=64*MIB,disk=8192*MIB)
SHA={
    B51:'4bbad48be93231a5b6973776e14e5cf3711c97b98504524552a3eb942fc8148b',
    B52:'ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc',
    B54:'a161bc3c54270aeab1007123e9e8725591d4d61262c038567d4a6b44b563bddb',
    B55:'122d7df8c71dc001796f1e489f814474cf22594ea6c18b42ee2e6c59aceb51fb',
    B56:'731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d',
}
OPEN_RUN='2b6290a091384a51b1668a4d7260ae79'
B51_RUN='6b9fcf3a7a1c49dd83be12172ccff099'
SCOPE_NOTE='B57 controller dispatch from REF_REDACTED, four-anchor 5056 keys'
PINNED_AT_BOOT=(
    'C_REAL价格265共享接入_v44','C_有限窗口135共享上下文_v39','C_蜡烛61共享上下文_v41',
    'B_递归77共享上下文_v28','D_REAL统一计算入口_v46','B_最终计算组合入口候选_v46',
    'B_正式范围八类最小适配审计_v47','C_横截面时序组合计算_v2',
)


def check(ok,why):
    if not ok:
        raise ValueError(why)


def now():
    return datetime.now(ZoneInfo('Australia/Melbourne')).isoformat()


def sha(b):
    return sha256(memoryview(b)).hexdigest()


def canonical(o):
    return json.dumps(o,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def output_bytes():
    return sum(p.stat().st_size for p in H.rglob('*') if p.is_file())


class Inputs:
    def __init__(self,mode):
        self.mode=mode
        self.allowed={}
        self.opens=Counter()
        self.counts=Counter()
        self.events=[]
        sys.addaudithook(self.audit)

    def allow(self,p,kind='control'):
        p=Path(p).resolve()
        check(self.allowed.setdefault(p,kind)==kind,'MIXED_INPUT_CATEGORY:'+str(p))
        return p

    def audit(self,event,args):
        if event not in ('open','ctypes.dlopen') or not isinstance(args[0],(os.PathLike,str,bytes)):
            return
        p=Path(os.fsdecode(args[0])).resolve()
        if not p.is_relative_to(BOARD):
            return
        if event=='open' and args[2]&(os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR):
            check(p.is_relative_to(H),'B57_WRITE_OUTSIDE_SCOPE:'+str(p))
            return
        if p.is_relative_to(H):
            return
        kind=self.allowed.get(p)
        runtime=N.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
        if kind is None and p.is_relative_to(runtime) and p.suffix in {'.py','.pyc','.so'}:
            kind=self.allowed.setdefault(p,'control')
        check(kind in {'control','reference','cache','open'},'B57_UNALLOWLISTED_READ:'+str(p))
        if kind!='control':
            check(self.mode=='calculate' and self.opens[p]==0,'B57_WRONG_MODE_OR_DUPLICATE_BODY_OPEN:'+str(p))
        size=p.stat().st_size
        check(self.counts[kind]+size<=CAP[kind],'B57_PRE_READ_CAP:'+kind)
        self.counts[kind]+=size
        self.opens[p]+=1
        self.events.append(dict(path=str(p),category=kind,bytes=size,count=self.opens[p],event=event))

    def buffer(self,p,pin,kind='control'):
        p=self.allow(p,kind)
        b=p.read_bytes()
        if isinstance(pin,str):
            check(sha(b)==pin,'SHA_DRIFT:'+str(p))
        else:
            check((len(b),sha(b))==(pin['bytes'],pin['sha256']),'SIZE_OR_SHA_DRIFT:'+str(p))
        return b

    def manifest(self,folder):
        return {r['relative_path']:r for r in json.loads(self.buffer(folder/'delivery_manifest.json',SHA[folder]))['files']}

    def load(self,p,pin):
        return json.loads(self.buffer(p,pin))

    def read_table(self,p,pin,kind,expected_rows):
        raw=self.buffer(p,pin,kind)
        table=pq.read_table(pa.BufferReader(raw),use_threads=False)
        cost=len(raw)+table.nbytes
        check(cost<=CAP[kind] and table.num_rows==expected_rows,'ENCODED_DECODED_PAYLOAD_CAP_OR_ROWS:'+kind)
        return table,cost


def module(name,path,raw):
    m=ModuleType(name)
    m.__file__=str(path)
    sys.modules[name]=m
    exec(compile(raw,str(path),'exec'),vars(m))
    return m


def persist(path,o):
    b=canonical(o)+b'\n'
    check(output_bytes()+len(b)<=CAP['output'],'B57_JSON_OUTPUT_CAP')
    with path.open('xb') as f:
        f.write(b)
        f.flush()
        os.fsync(f.fileno())


def preflight(inputs):
    free=shutil.disk_usage(H).free
    check(free>=CAP['disk']+CAP['output'],'B57_DISK_RESERVE')
    m={k:inputs.manifest(k) for k in SHA}
    def load(k,name):
        return inputs.load(k/name,m[k][name])
    b56=load(B56,'CODE_READY.json')
    check(b56['b54_manifest']['sha256']==SHA[B54] and
          b56['source']==m[B56]['price_native.py'],'B57_B56_SOURCE_AND_B54_PLAN_PIN')
    plan=load(B54,'open_projection_plan.json')
    b54p=m[B54]['open_projection_plan.json']
    check(b54p==b56['b54_plan'] and plan['expected_keys']==5056 and len(plan['native_ids'])==14,'EXACT_SCOPE_AUTHORITY')
    confirmed={
        'B52真实供给准备中控限定验收_v1.json': SHA[B52],
        'B55_2真实开盘价窄表独立中控验收_v1.json': SHA[B55],
        'B56价格真实连接独立中控限定验收_v1.json': SHA[B56],
    }
    decisions={}
    for name,pin in confirmed.items():
        path=inputs.allow(CTL/name)
        raw=path.read_bytes()
        check(pin in raw.decode(),'CONTROLLER_ACCEPTANCE_BINDING:'+name)
        decisions[str(path)]=sha(raw)
    b52=load(B52,'prepared_binding.json')
    bindings=load(B52,'bindings.json')
    b51_path=B51/'prepared_input_v1/observed_prices.parquet'
    b51_pin=m[B51]['prepared_input_v1/observed_prices.parquet']
    cache=b52['input_value_store']
    check(cache['path']==str(b51_path) and cache['sha256']==b51_pin['sha256']
          and cache['bytes']==b51_pin['bytes']==b51_path.stat().st_size,'B57_B51_CACHE_PIN')
    ledger=load(B51,'prepared_input_v1/source_ranges_ledger.json')
    completion=load(B51,'prepared_input_v1/completion.json')
    check(completion['run_id']==ledger['run_id']==b52['expected_run_id']==B51_RUN and ledger['complete'] is True
          and sha(canonical(ledger))==completion['ledger_sha256']==b52['manifest']['read_ledger_sha256'],
          'B57_ADOPTED_B51_EXHAUSTION')
    opens=load(B55,'prepared_open_v1/completion.json')
    open_path=B55/'prepared_open_v1/open_observed.parquet'
    open_pin=m[B55]['prepared_open_v1/open_observed.parquet']
    check(opens['state']=='EXHAUSTED_SUCCESS' and opens['origin']=='REAL'
          and opens['open_plan_sha256']==b54p['sha256'] and opens['projection_run_id']==OPEN_RUN
          and opens['b51_projection_run_id']==B51_RUN and opens['projection_rows']==35128
          and opens['open_parquet_bytes']==open_pin['bytes']==open_path.stat().st_size
          and opens['open_parquet_sha256']==open_pin['sha256'],'B57_ADOPTED_B55_2_EXHAUSTION')
    refs={}
    for r in b52['reference_bytes_source_pins']:
        name=Path(r['path']).name
        p=B52/'public_reference_buffers'/name
        pin=m[B52]['public_reference_buffers/'+name]
        check(name not in refs and (r['bytes'],r['sha256'])==(pin['bytes'],pin['sha256'])
              and pin['bytes']==p.stat().st_size,'B57_REUSED_B52_REFERENCE_PIN')
        refs[name]=(p,pin)
    check(len(refs)==3 and sum(x[1]['bytes'] for x in refs.values())<=CAP['reference'],'EXACT_THREE_REFERENCE_COPIES')
    for b in bindings.values():
        inputs.allow(b['path'])
    for b in inputs.load(bindings['b49_public_pins.json']['path'],bindings['b49_public_pins.json']).values():
        inputs.allow(b['path'])
    module('kernel_binding',B52/'kernel_binding.py',inputs.buffer(B52/'kernel_binding.py',m[B52]['kernel_binding.py']))
    supply=module('_b57_b52_supply',B52/'supply.py',inputs.buffer(B52/'supply.py',m[B52]['supply.py']))
    price=module('_b57_b56_price',B56/'price_native.py',inputs.buffer(B56/'price_native.py',m[B56]['price_native.py']))
    inputs.allow(A62/'delivery_manifest.json')
    inputs.allow(A62/'scoped.py')
    for d in PINNED_AT_BOOT:
        inputs.allow(N/d/'delivery_manifest.json')
    api=price.NativeAPI(price.REAL,on_public_pins=lambda pins:[inputs.allow(p) for p in pins])
    scope=price.plan_scope(api)
    by_native=price.scheduled_natives(api)
    expected={tuple(k) for k in scope['keys']}
    check(len(expected)==len(scope['keys'])==5056 and len(api.engine.sources)==265 and
          len(by_native)==14 and sum(map(len,by_native.values()))==16,'B57_KEYSET_COUNTS')
    check(set(by_native)==set(plan['native_ids']) and scope['schedules']==plan['scope'],'B57_NATIVE_TARGET_CLOCKS')
    meta=dict(authority=SCOPE_NOTE,controller_acceptance_file_sha256=decisions,source_count=265,
              components_per_security_period=316,unique_native=14,expected_rows=5056,
              plan_sha256=b54p['sha256'],scope_keys_sha256=sha(canonical(sorted(expected))),
              assumptions='Strict next XNAS session close model. Actual publication unknown.',
              input_pins={k.name:SHA[k] for k in SHA},caps=CAP,initial_disk_free=free,
              planned_batches={str(pid):s for pid,s in by_native.items()},body_reads=0)
    return meta,supply,price,api,by_native,expected,b52,ledger,completion,opens,(b51_path,b51_pin),(open_path,open_pin),refs


def row_key(r):
    return (r['source_id'],r['period_id'],r['security_id'],r['component_id'])


def quality_checks(rows,pid,schedules,api,expected):
    signal={q['period_id']:q for q in schedules}
    actual=[row_key(r) for r in rows]
    check(len(actual)==len(set(actual)) and set(actual)==expected,'B57_NATIVE_EXACT_KEYSET')
    clock=api.engine.finite.CLOCK
    for r in rows:
        q=signal[r['period_id']]
        raw=r['raw']
        k=r['scalar_kind']
        check(r['native_security_id']==pid and r['security_id']==f'SHARADAR:{pid}' and r['origin']=='REAL'
              and r['status'] in {'FINITE','SOURCE_NULL','HELD'} and k in {'float64','integer'}
              and (type(raw) is (float if k=='float64' else int) and math.isfinite(raw) if r['status']=='FINITE' else raw is None),
              'B57_RESULT_ORIGIN_SCHEMA_OR_NUMERICAL_TYPE')
        check(r['score'] is None and r['actual_published_at'] is None and r['actual_available_at'] is None,
              'B57_UNREQUESTED_SCORE_OR_INVENTED_ACTUAL_CLOCK')
        at=r.get('latest_input_available_at')
        check(r['observation_endpoint']==q['observation_endpoint'] and
              clock(r['signal_available_at'])==clock(q['signal_at']) and
              (at is None or clock(at)<=clock(q['signal_at'])),'B57_MODELLED_INPUT_OR_SIGNAL_CLOCK')
        check(type(r['dependency_locators']) is list and
              all(s.startswith('B54_REAL:') for s in r['dependency_locators']),'B57_WRONG_PHYSICAL_SOURCE_LOCATOR')
        seed=api.engine.seeds.get(r['source_id'])
        if seed and r['observation_endpoint']<seed:
            check(r['status']=='SOURCE_NULL' and r['reason_codes']==['BEFORE_REGISTERED_SEED'],
                  'B57_REGISTERED_PRESEED_NULL')


class CappedFile:
    def __init__(self, stream, limit):
        self.stream=stream
        self.limit=limit

    def write(self,b):
        check(self.stream.tell()+len(b)<=self.limit,'B57_COMPRESSED_PART_CAP')
        return self.stream.write(b)

    def flush(self):
        return self.stream.flush()


def checkpoint(stage,pid,period,rows,resume):
    name=f'{pid}_{period}'
    target=stage/(name+'.jsonl.gz')
    partial=stage/(name+'.jsonl.gz.partial')
    limit=CAP['output']-output_bytes()-MIB
    check(limit>0 and not target.exists(),'B57_PART_CAP_OR_CONFLICT')
    plain=sha256()
    plain_bytes=0
    with partial.open('xb',buffering=0) as writer:
        with gzip.GzipFile(filename='',fileobj=CappedFile(writer,limit),mode='wb',mtime=0,compresslevel=6) as z:
            for r in rows:
                b=canonical(r)+b'\n'
                plain_bytes+=len(b)
                plain.update(b)
                z.write(b)
        writer.flush()
        os.fsync(writer.fileno())
    back=sha256()
    keys=[]
    with gzip.open(partial,'rb') as g:
        for line in g:
            back.update(line)
            keys.append(row_key(json.loads(line)))
    check(back.hexdigest()==plain.hexdigest() and keys==[row_key(r) for r in rows],'B57_OUTPUT_READBACK')
    compressed=sha256()
    with partial.open('rb') as f:
        for b in iter(lambda:f.read(MIB),b''):
            compressed.update(b)
    check(rss()<=CAP['rss'] and shutil.disk_usage(H).free>=CAP['disk'],'B57_PART_RSS_OR_DISK')
    part=dict(path=target.name,native_id=pid,period_id=period,
              resume_identity=resume,plain_sha256=plain.hexdigest(),plain_bytes=plain_bytes,
              compressed_sha256=compressed.hexdigest(),compressed_bytes=partial.stat().st_size,
              key_sha256=sha(canonical(keys)),rows=len(rows),states=dict(Counter(r['status'] for r in rows)),
              early_registered_seed_null=sum(r['reason_codes']==['BEFORE_REGISTERED_SEED'] for r in rows),
              locator_refs=sum(len(r['dependency_locators']) for r in rows),
              certified_payloads=sum(r.get('certificate') is not None for r in rows))
    os.rename(partial,target)
    persist(stage/(name+'.commit.json'),part)
    print(json.dumps(dict(stage='ATOMIC_PART_COMMITTED',pid=os.getpid(),native=pid,period=period,rows=len(rows),
                          compressed_bytes=part['compressed_bytes'])),flush=True)
    return part,keys


def perform(data,inputs,t,run):
    meta,supply,price,api,by_native,expected,b52,ledger,completion,opens,cache_input,open_input,refs=data
    refs_raw={k:inputs.buffer(path,pin,'reference') for k,(path,pin) in refs.items()}
    table,cache_cost=inputs.read_table(*cache_input,'cache',46114)
    open_table,open_cost=inputs.read_table(*open_input,'open',35128)
    prepared=supply.Pilot(supply.REAL).prepare(table,ledger,refs_raw,completion=completion,expected_run_id=B51_RUN)
    check(prepared.describe()==b52['manifest'] and prepared.fingerprint()==b52['prepared_fingerprint'],
          'B57_RECONSTRUCTED_EXACT_B52_PREPARE')
    del table,refs_raw
    resume=run['resume_identity']
    stage=H/'partial_pilot'
    joined=price.prepare_real_natives(api,prepared,open_table,opens,current_projection_run_id=OPEN_RUN)
    parts=[]
    started_pids=[]
    all_keys=set()
    for pid,p,q in joined:
        if not started_pids:
            persist(stage/'join_verified.json',dict(state='EXACT_REAL_JOIN_BEFORE_FORMULAS',rows=opens['projection_rows'],
                    origin='REAL',b52_fingerprint=b52['prepared_fingerprint'],open_content_sha256=opens['open_content_sha256'],
                    cache_combined_encoded_decoded_bytes=cache_cost,open_combined_encoded_decoded_bytes=open_cost,
                    input_cache_open_counts={str(cache_input[0]):inputs.opens[cache_input[0]],str(open_input[0]):inputs.opens[open_input[0]]},
                    formula_calls=0,resume_identity=resume))
            print(json.dumps(dict(stage='REAL_JOIN_VERIFIED',keys=35128,cache_mixed_bytes=cache_cost,
                                  open_mixed_bytes=open_cost,pid=os.getpid())),flush=True)
        check(pid not in started_pids and q==by_native[pid] and rss()<=CAP['rss'],'B57_PER_NATIVE_EXECUTION_SCOPE')
        started_pids.append(pid)
        run['formula_calls_started'].append(pid)
        rows=api.calculate(p,q)
        run['formula_calls_returned'].append(pid)
        check(rss()<=CAP['rss'],'B57_FORMULA_PEAK_RSS')
        for r in rows:
            check(r['availability_model_id']==price.MODEL,'B57_WRONG_ASSUMPTION_MODEL')
        e={k for k in expected if k[2]==f'SHARADAR:{pid}'}
        quality_checks(rows,pid,q,api,e)
        for a in q:
            period=a['period_id']
            pack=[r for r in rows if r['period_id']==period]
            check(len(pack)==316,'B57_PART_EXPECTED_COMPONENTS')
            part,keys=checkpoint(stage,pid,period,pack,resume)
            check(not (all_keys & set(keys)),'B57_DUPLICATE_COMMITTED_KEY')
            all_keys.update(keys);parts.append(part)
            run['committed_parts'].append(part['path'])
        del rows,pack,p
        # These existing helpers hold only derived results for one exact prefix.
        api.engine.runtime.ht_cache.clear()
        api.engine.runtime.cert_cache.clear()
    check(set(started_pids)==set(by_native) and len(parts)==16 and all_keys==expected,'B57_FINAL_OUTPUT_EXACT_ALL_KEYS')
    states=Counter()
    for part in parts:
        states.update(part['states'])
    result=dict(state='COMPUTED_FORMULA_TRIAL_PENDING_INDEPENDENT_QA',origin='REAL',pid=os.getpid(),
        resume_identity=resume,schedule_scope=meta['planned_batches'],scope_keys_sha256=meta['scope_keys_sha256'],
        formula_calls=14,source_count=265,native_count=14,rows=len(all_keys),states=dict(states),parts=parts,
        preseed_structural_nulls=sum(p['early_registered_seed_null'] for p in parts),
        dependency_locator_occurrences=sum(p['locator_refs'] for p in parts),
        reference_encoded_bytes=inputs.counts['reference'],cache_encoded_plus_decoded_bytes=cache_cost,
        open_encoded_plus_decoded_bytes=open_cost,read_counts=dict(inputs.counts),input_opens=inputs.events,
        rss_bytes=rss(),wall_seconds=monotonic()-t,threads=dict(compute=pa.cpu_count(),io=pa.io_thread_count()),
        b51_run_id=B51_RUN,open_run_id=OPEN_RUN,raw_source_opens=0,old_result_opens=0,labels=0,ic=0,groups=0,backtests=0,effects=0)
    persist(stage/'result_manifest.json',result)
    check(not (H/'computed_pilot_v1').exists(),'B57_COMMITTED_ROOT_CONFLICT')
    os.rename(stage,H/'computed_pilot_v1')
    print(json.dumps(dict(stage='B57_5056_COMPUTED',pid=os.getpid(),rows=result['rows'],states=states,
                          preseed=result['preseed_structural_nulls'],rss=result['rss_bytes'],elapsed=result['wall_seconds'])),flush=True)


def main():
    t=monotonic()
    check(sys.argv[1:] in (['preflight'],['calculate']),'B57_EXPLICIT_MODE_REQUIRED')
    mode=sys.argv[1]
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    inputs=Inputs(mode)
    run=dict(formula_calls_started=[],formula_calls_returned=[],committed_parts=[])
    stage=None
    try:
        data=preflight(inputs)
        meta=data[0]
        if mode=='preflight':
            persist(H/'preflight.json',dict(**meta,control_bytes=inputs.counts['control']))
            print(json.dumps(dict(status='B57_PREFLIGHT_ONLY',expected_keys=5056,pid=os.getpid(),
                                  control_bytes=inputs.counts['control'],body_bytes=0)),flush=True)
            return
        check(not (H/'started.json').exists(),'B57_NO_UNAPPROVED_REPLAY')
        saved=json.loads((H/'preflight.json').read_text())
        for k in ('source_count','expected_rows','scope_keys_sha256','plan_sha256','input_pins','planned_batches','caps'):
            check(saved[k]==meta[k],'B57_PREFLIGHT_SCOPE_DRIFT:'+k)
        identity=dict(manifests=meta['input_pins'],plan_sha256=meta['plan_sha256'],scope_keys_sha256=meta['scope_keys_sha256'],
                      b51_run_id=B51_RUN,open_run_id=OPEN_RUN,executable_sha256=sha(Path(__file__).read_bytes()))
        run['resume_identity']=sha(canonical(identity))
        stage=H/'partial_pilot'
        stage.mkdir()
        persist(H/'started.json',dict(pid=os.getpid(),local_time=now(),identity=identity,**run))
        print(json.dumps(dict(stage='B57_STARTED',pid=os.getpid(),resume_identity=run['resume_identity'])),flush=True)
        perform(data,inputs,t,run)
    except BaseException:
        at=stage if stage and stage.exists() else H
        p=at/(mode+'_failure.json')
        if not p.exists():
            persist(p,dict(pid=os.getpid(),mode=mode,error=traceback.format_exc(),actual_reads=inputs.events,
                           read_bytes=dict(inputs.counts),rss_bytes=rss(),automatic_replay=False,**run))
        raise


if __name__=='__main__':
    main()
