"""Exercise A73's orchestration with synthetic inputs and no factor engine."""
from collections import Counter
from datetime import date
from pathlib import Path
import json
import os
import shutil
import time
from types import SimpleNamespace
from uuid import uuid4

import pyarrow as pa

import local_repro as checks

H=checks.H
A=checks.A


def budget_test(scratch):
    d=scratch/'budget'
    d.mkdir()
    (d/'prior-owned.synth').write_bytes(b'x'*4096)
    ns=dict(globals(),H=d,CAP={'output':2048,'disk':0,'rss':1},rss=lambda:0)
    checks.checked_code('prepare_bucket.py',('need','space','sync','persist','canonical','save'),ns)
    errors=[]
    for name in ('ordinary.synth','failed_H1_synth.json'):
        try:
            ns['save'](d/name,{'synthetic':'pending exception evidence'})
        except ValueError as e:
            errors.append(str(e))
    checks.check('exhausted_shared_output_cap_blocks_failure_receipt_too',
                 errors==['OUTPUT_RSS_OR_DISK_CAP']*2 and not (d/'failed_H1_synth.json').exists(),errors)


def phase_test(scratch):
    d=scratch/'simulated_phases'
    d.mkdir()
    ns=dict(globals(),H=A, PROFILE='C84_SYNTHETIC',A71='unused',A72='unused2',sha=lambda b:checks.sha256(b).hexdigest())
    checks.checked_code('prepare_bucket.py',('need','canonical','sync'),ns)
    checks.checked_code('thinrunner.py',('staged_phase_axis','run_phase'),ns)
    sha,canon=ns['sha'],ns['canonical']
    p1,p2='201001','201012'
    dates=['2010-01-29','2010-12-31']
    native=42
    source='SYNTHETIC'
    keys=[(p1,native,source,'raw'),(p2,native,source,'raw')]
    def phase(key):
        dig=sha(canon([key]))
        return dict(periods=[key[0]],microbatches=[dict(keys=1,sequence=1,native_ids=[native],
                    expected_canonical_key_sha256=dig)],keys=1,key_sha256=dig)
    plan=dict(exact_scope=dict(source_ids=[source],keys=2,native_ids=[native],canonical_keys_sha256=sha(canon(keys)),
                membership={p:[native] for p in (p1,p2)},scheduled_clocks={
                    p:dict(observation_endpoint=day,signal_available_at='MODEL_TEST',qualification_model_clock='MODEL_TEST')
                    for p,day in zip((p1,p2),dates)}),
              phase_keys={'H1':phase(keys[0]),'H2':phase(keys[1])})
    request=[]
    engine_access=[]
    class Cache:
        cache_physical_events=[]
        cache_decode_bytes=0
        def native(self,n,cap):
            request.append([n,cap])
            return pa.table({'date':pa.array([date.fromisoformat(day) for day in dates if day<=cap],pa.date32())})
    class Engine:
        origin='ARTIFICIAL_TEST_ONLY'
        bindings={}
        def calculate(self,n,table,session,refs,spaces,targets,identity):
            for target in targets:
                engine_access.append([target['period_id'],target['observation_end'],
                    [day.isoformat() for day in table['date'].to_pylist()]])
                yield {'period_id':target['period_id'],'scope_profile':'SYNTHETIC_STUB'}
    class Stub:
        def __init__(self,*a):
            pass
        def sidecar(self,n,table):
            return {'path':'synthetic'},[]
        def pack(self,codec,folder,producer,geom,coords):
            rows=list(producer)
            matches=[k for k in keys if k[0] in [v['period_id'] for v in rows]]
            return dict(keys=len(matches),key_sha256=sha(canon(matches)),files={})
    codec=SimpleNamespace(Geometry=lambda *a:None)
    rx=SimpleNamespace(import_member=lambda *a:codec,count=Counter())
    ns.update(LocalCodec=Stub,settings_from_A72=lambda *a:{},save=lambda p,x:checks.write(p,canon(x)),rss=lambda:0,
              concrete_target=lambda scope,n,m:dict(period_id=m,observation_end=scope['scheduled_clocks'][m]['observation_endpoint']))
    result=ns['run_phase'](d,'baseline',rx,Engine(),plan,Cache(),None,None,None,None,{})
    checks.check('H1_engine_call_receives_year_max_input_but_distinct_own_target_endpoint',
                 engine_access[0]==[p1,dates[0],dates],engine_access)
    checks.check('baseline_repeats_native_request_across_H1_and_H2',
                 request==[[native,dates[1]],[native,dates[1]]] and result['counts']['engine_native_calls']==2,request)


if __name__=='__main__':
    print(f'C84 addendum PID {os.getpid()}',flush=True)
    scratch=H/'fixture_run3'
    scratch.mkdir()
    budget_test(scratch)
    phase_test(scratch)
    checks.OUT.update(pid=os.getpid(),paid_or_old_real_values_opened=0,factor_calls=0)
    checks.write(H/'local_addendum_result.json',json.dumps(checks.OUT,ensure_ascii=False,indent=2).encode())
    print(f'C84 addendum OK {len(checks.OUT["checks"])}',flush=True)
