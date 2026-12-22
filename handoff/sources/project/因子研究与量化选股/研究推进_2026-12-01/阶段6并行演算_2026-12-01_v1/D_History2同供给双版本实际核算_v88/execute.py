"""D88 one-pass, scope-pinned History2 comparison with pre-arithmetic snapshots."""
import argparse
from collections import Counter
from contextlib import contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback
from types import FunctionType, ModuleType, SimpleNamespace

import numpy as np
import pyarrow as pa

H = Path(__file__).resolve().parent
CTL = H.parents[2]/'中控/新中控接手_2026-12-01'
RELEASE = CTL/'D88历史两指标同供给双版本实际演算放行_v1.json'
RELEASE_SHA = '64cd2dacb1e4539229ae14c8efd2d01ebc0e8f79b18ddbdaf0a229694672936b'


def need(ok, explanation):
    if not ok:
        raise ValueError(explanation)


def clone(fn, **changes):
    return FunctionType(fn.__code__, {**fn.__globals__, **changes}, fn.__name__,
                        fn.__defaults__, fn.__closure__)


class Controls:
    def __init__(self):
        self.reads = []

    def read(self, path, expected=None):
        path = Path(path)
        need(path.is_absolute() and path.resolve()==path, 'EXACT_ABSOLUTE_CONTROL_PATH')
        raw = path.read_bytes()
        pin = dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        self.reads.append(pin)
        need(expected is None or expected in (pin, pin['sha256']), 'CONTROL_PIN_MISMATCH: '+str(path))
        return raw

    def pinned(self, pin):
        return self.read(pin['path'],pin)

    def obj(self, pin):
        return json.loads(self.pinned(pin))

    @contextmanager
    def modules(self, members):
        old = {name:sys.modules.get(name) for name,_ in members}
        loaded = {}
        try:
            for name,pin in members:
                raw = self.pinned(pin)
                mod = ModuleType(name)
                mod.__file__ = pin['path']
                sys.modules[name] = loaded[name] = mod
                exec(compile(raw,pin['path'],'exec'),mod.__dict__)
            yield loaded
        finally:
            for name, prior in old.items():
                if prior is None:
                    sys.modules.pop(name,None)
                else:
                    sys.modules[name] = prior


def preflight(ctl, release, *, fixture=False):
    need(release==RELEASE and release.resolve()==release,'EXACT_CONTROLLER_RELEASE_PATH')
    r = json.loads(ctl.read(release,RELEASE_SHA))
    need(r['status']=='D88_PAIRED_STRICT_CONDITIONAL_REAL_CALCULATION_RELEASED'
         and Path(r['output_directory'])==H and r['read_once_shared_provider'] is True
         and r['original_source_reads'] is r['effects'] is r['future_labels'] is False
         and r['D84_immutable'] is True,'EXACT_D88_RELEASE_SCOPE')
    config = ctl.obj(r['configuration'])
    adoption = ctl.obj(r['independent_public_acceptance'])
    candidate = ctl.obj(config['producer_candidate'])
    manifest = ctl.obj(r['producer'])
    need(config['status']=='CONTROLLER_ADOPTED_PREDECLARED_LOCAL_CALCULATION_VARIANT_NOT_HUMAN_RULE_APPROVAL'
         and config['adopted_before_real_values'] is True and config['effect_labels'] is False
         and all(candidate[k]==v for k,v in config.items() if k in candidate and k!='status')
         and config['producer_candidate']==manifest['members']['proposed_configuration_v2.json']
         and adoption['status']=='PASS_PUBLIC_CODE_PINS_AND_ARTIFICIAL_COUNTEREXAMPLES_ONLY'
         and adoption['real_data_impact_verified'] is adoption['effects'] is False
         and adoption['checks']==31,'D87_CODE_ACCEPTANCE_AND_ADOPTED_CONFIG')
    pins = config['frozen_pins']
    plan = ctl.obj(pins['target_plan'])
    base = ctl.obj(pins['strict_baseline'])
    d83 = ctl.obj(pins['D83_producer'])
    need(base['immutable_source_plan']==pins['target_plan'] and base['source_producer']==pins['D83_producer']
         and r['readset']==pins['prepared_readset']==plan['prepared_readset']==config['readset']
         and r['caps']==config['prospective_caps'] and plan['target_keys']==config['targets']
         and r['input_objects']==config['exact_prepared_objects']==535
         and r['input_bytes']==config['exact_prepared_bytes']==r['caps']['prepared_bytes']==39140529
         and r['rows_per_arm']==config['rows_per_arm']==len(plan['target_keys'])==32
         and config['run_strict_and_conditional_on_same_provider_instance'] is True
         and r['expected_rows']==config['total_paired_rows']==64,
         'EXACT_INPUT_OUTPUT_AND_STRICT_BASELINE_PINS')
    ip = ctl.obj(r['readset'])
    need(len(ip['nodes'])==r['nodes']==config['node_count']==69,'EXACT_NODES')
    paths = [ip['roster'],*ip['references'],*(f for part in ip['ordered_tape_parts'].values()
                                          for f in part['tapes'].values())]
    need(len(paths)==len({v['path'] for v in paths})==r['input_objects']
         and sum(v['bytes'] for v in paths)==r['input_bytes'],'EXACT_DEDUPLICATED_READSET')
    refs = {Path(x['path']).stem:dict(manifest=pins['strict_baseline'],anchor_part=x) for x in base['linked_parts']}
    need(refs.keys()==plan['anchors'].keys(),'EXACT_HISTORICAL_ANCHOR_PINS')
    code = [(Path(n).stem,d83['members'][n]) for n in ('make_plan.py','history2.py','run.py')]
    if fixture:
        code.append(('test_history2',d83['members']['test_history2.py']))
    code.extend((Path(n).stem,manifest['members'][n]) for n in ('provider_v2.py','observed_v2.py','dual.py'))
    with ctl.modules(code) as mods:
        engine, original, dual = (mods[k] for k in ('history2','run','dual'))
        plan_control = [plan['code'][n] for n in ('provider','prepared','orchestrator',
                                                'context','predictors','rd_policy')]
        service = original.load_service(plan)
        math = engine.history_components(plan['code'])
        fixed, collect = dual.load_service(service)
        need(collect.__globals__['HistoryProvider'] is fixed and fixed.__base__ is service.HistoryProvider
             and set(config['variants'])==set(engine.SOURCES),'EXACT_SHARED_D87_PROVIDER_BOUND')
    bootstrap = sum(x['bytes'] for x in (*ctl.reads,*plan_control))
    need(bootstrap<r['caps']['control_bytes'],'BOOTSTRAP_EXACT_CONTROL_CAP')
    return SimpleNamespace(release=r,config=config,plan=plan,ip=ip,paths=paths,refs=refs,mods=mods,
        engine=engine,original=original,dual=dual,service=service,math=math,fixed=fixed,collect=collect,
        bootstrap=bootstrap,bootstrap_pins=[*ctl.reads,*plan_control])


class Output:
    def __init__(self,out,payload,cap,rss):
        self.out, self.payload, self.cap, self.rss = out,payload,cap,rss
        self.raw = self.z = self.name = None
        self.count = 0

    def size(self):
        return sum(f.stat().st_size for f in self.out.iterdir() if f.is_file())

    def budget(self,additional=0):
        need(self.rss()<=self.cap['rss_bytes']
             and self.size()+additional<=self.cap['output_bytes'],'D88_OUTPUT_OR_RSS_CAP')

    def binary(self,name,write):
        temp = self.out/(name+'.pending')
        with temp.open('xb') as f:
            write(f)
            f.flush()
            os.fsync(f.fileno())
        self.budget()
        temp.rename(self.out/name)

    def json(self,name,value):
        raw = self.payload(value)
        self.budget(len(raw))
        self.binary(name,lambda f:f.write(raw))

    def audit(self,arm,record):
        name = arm+'_'+record['anchor']+'.reference.jsonl.gz'
        if self.raw is None:
            self.raw = (self.out/(name+'.pending')).open('xb')
            self.z = gzip.GzipFile(filename='',mode='wb',compresslevel=4,fileobj=self.raw,mtime=0)
            self.name = name
        need(self.name==name,'D88_REFERENCE_ANCHOR_OR_ARM_DRIFT')
        self.z.write(self.payload(record))
        self.count += 1
        ready = record['kind']=='PRE_MATH_BOUNDARY'
        if ready or self.count%256==0:
            self.z.flush()
            self.raw.flush()
            if ready:
                os.fsync(self.raw.fileno())
            self.budget()

    def close(self,commit=False):
        if self.raw is None:
            return
        name = self.name
        self.z.close()
        self.raw.flush()
        self.raw.close()
        self.raw = self.z = self.name = None
        if commit:
            self.budget()
            (self.out/(name+'.pending')).rename(self.out/name)


def strict_engine(engine, audit):
    class StrictSnapshot(engine.Supply):
        def __init__(self,provider,math,anchor,source,period):
            component = SimpleNamespace(**vars(math.k))
            traced = SimpleNamespace(**(vars(math)|{'k':component}))
            super().__init__(provider,traced,anchor,source,period)
            original_rank,original_rd = component.rank_cohort,component.rd_cohort
            self.visited = set()

            def ranks(current,previous,pool):
                key = self.rank_key
                for sid in pool:
                    self.trace(key,'STRICT_RANK_MEMBER_INPUT',security_id=sid,
                               current=current[sid],lag=previous[sid])
                self.trace(key,'PRE_MATH_BOUNDARY',stage='rank',members=len(pool))
                return original_rank(current,previous,pool)

            def rd(histories,pool,m):
                self.trace(self._key(m),'PRE_MATH_BOUNDARY',stage='rd_cohort',
                           members=len(pool),history_members=len(histories))
                return original_rd(histories,pool,m)

            component.rank_cohort,component.rd_cohort = ranks,rd
            traced.rd_receipt = clone(math.rd_receipt,k=component)

        def trace(self,key,kind,**meta):
            audit(dict(anchor=self.period,source_id=self.source,node=key,kind=kind,**meta))

        def ranks(self,m):
            self.rank_key = self.ranks_by_month[m]['rank']
            return super().ranks(m)

        def carrier(self,m,sid):
            cell,refs = super().carrier(m,sid)
            self.trace(self._key(m),'STRICT_TARGET_CARRIER',security_id=sid,carrier=cell,refs=refs)
            return cell,refs

        def history(self,m,sid):
            rows,reason,refs = super().history(m,sid)
            if (m,sid) not in self.visited:
                self.visited.add((m,sid))
                self.trace(self._key(m),'STRICT_RD_MEMBER_INPUT',security_id=sid,rows=rows,reason=reason)
            return rows,reason,refs

    return SimpleNamespace(**(vars(engine)|{'calculate':clone(engine.calculate,Supply=StrictSnapshot)}))


def snapshot(out, binding, provider, reader):
    roster = provider.roster
    nodes = binding.ip['nodes']
    dates = [part['node']['date_key'] for part in nodes]
    indexes = [roster.days[d] for d in dates]
    need(len(indexes)==69 and len(roster.native)==21052,'EXACT_ROSTER_SNAPSHOT_AXIS')
    def save(f):
        np.savez_compressed(f,native=np.asarray(roster.native,dtype=np.int64),state=roster.state[indexes],
                            reason=roster.reason[indexes],master_line=roster.master,exchange_line=roster.exchange[indexes],
                            sic_line=roster.sic[indexes],life_line=roster.life[indexes])
    out.binary('premath_rosters.npz',save)
    p = out.out/'premath_rosters.npz'
    out.json('premath_snapshot.json',dict(status='COMMITTED_BEFORE_ANY_HISTORY2_KERNEL',
        axes=dict(nodes=len(indexes),native_ids=len(roster.native),state_codes=dict(EXCLUDED=0,ELIGIBLE=1,UNKNOWN=2),
                  reason_dictionary=roster.reasons),
        node_order=[dict(n,counts=roster.nodes[n['node']['key']]['counts']) for n in nodes],
        membership_snapshot=dict(name=p.name,bytes=p.stat().st_size,sha256=hashlib.file_digest(p.open('rb'),'sha256').hexdigest()),
        input_objects=len(reader.seen),prepared_bytes=reader.total,targets=binding.config['targets'],
        adopted_variants=binding.config['variants'],provider_class=type(provider).__name__,
        provider_identity=id(provider),provider_bind_counts=dict(provider.bind_counts),
        unresolved_notice_date_claims=len(provider.timing_gaps),
        strict_D84_metadata_refs=binding.refs,actual_available_at=None,actual_published_at=None))


def execute(binding,out):
    r = binding.release
    cap = r['caps']
    need(out==H/'run_v1' and not out.exists() and shutil.disk_usage(H).free>=cap['disk_reserve_bytes']+cap['output_bytes'],
         'D88_EXCLUSIVE_RUN_CHILD_AND_RESERVE')
    pa.set_cpu_count(cap['threads'])
    pa.set_io_thread_count(cap['threads'])
    out.mkdir()
    t0 = time.monotonic()
    writer = Output(out,binding.original.payload,cap,binding.original.rss)
    with (out/'read_ledger.jsonl').open('x') as log:
        service = binding.service
        reader = service.BoundReader(dict(cap,control_bytes=cap['control_bytes']-binding.bootstrap),log)
        service.event(log,dict(status='D88_STARTED',pid=os.getpid(),output=out.name,
                              release_sha256=RELEASE_SHA,control_bootstrap_pins=binding.bootstrap_pins))
        print('D88_STARTED',os.getpid(),flush=True)
        try:
            p = binding.collect(binding.ip,reader,log)
            need(type(p) is binding.fixed and len(reader.seen)==535 and reader.total==39140529,
                 'SHARED_PROVIDER_SINGLE_PASS_COMPLETE')
            snapshot(writer,binding,p,reader)
            print('D88_PREMATH_COMMITTED',reader.total,binding.original.rss(),flush=True)
            engine = strict_engine(binding.engine,lambda row:writer.audit('strict_same_provider',row))
            def commit(arm,period,rows):
                writer.close(commit=True)
                writer.json(arm+'_'+period+'.json',binding.original.pack_anchor(rows))
                service.event(log,dict(status='ANCHOR_COMMITTED',arm=arm,period=period,rows=len(rows),
                                       rss=binding.original.rss(),seconds=time.monotonic()-t0))
                print('D88_ANCHOR_COMMITTED',arm,period,len(rows),binding.original.rss(),flush=True)
            strict,obs,accounts = binding.dual.calculate_dual(engine,p,binding.fixed,binding.plan,binding.math,
                binding.config,binding.refs,lambda row:writer.audit('conditional_subpool',row),commit)
            need(len(strict)==len(obs)==32 and all(r['origin']=='REAL' and r['actual_published_at'] is
                                                  r['actual_available_at'] is None for r in strict+obs),
                 'D88_64_COMPLETE_ACTUAL_CLOCKS_UNASSERTED')
            writer.json('results.json',dict(status='D88_ACTUAL_PAIRED_OUTPUT_PENDING_INDEPENDENT_QA',rows=64,
                arm_counts={name:dict(Counter(r['value_status'] for r in rows))
                    for name,rows in (('strict_same_provider',strict),('conditional_subpool',obs))},
                arm_reason_counts={name:dict(Counter(r['reason'] or 'FINITE' for r in rows))
                    for name,rows in (('strict_same_provider',strict),('conditional_subpool',obs))},
                accounting=accounts,provider_identity=id(p),same_provider=True,original_source_reads=0,
                effect_calls=0,prepared_reads=len(reader.seen),prepared_bytes=reader.total,
                control_bytes=binding.bootstrap+reader.control,rss_bytes=binding.original.rss(),
                threads=pa.cpu_count(),io_threads=pa.io_thread_count(),runtime_seconds=time.monotonic()-t0,
                D84_immutable=True))
            service.event(log,dict(status='D88_COMPLETE',rows=64,seconds=time.monotonic()-t0))
            writer.budget()
        except BaseException:
            writer.close()
            service.event(log,dict(status='D88_FAILED_RETAINED',started=len(reader.seen),bytes=reader.total,
                                   traceback=traceback.format_exc(),auto_retry=False))
            raise


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--release',type=Path,required=True)
    ap.add_argument('--execute',action='store_true')
    args = ap.parse_args()
    ctl = Controls()
    binding = preflight(ctl,args.release,fixture=not args.execute)
    if args.execute:
        execute(binding,H/'run_v1')
    else:
        from selftest import check_artificial
        check_artificial(binding)


if __name__ == '__main__':
    main()
