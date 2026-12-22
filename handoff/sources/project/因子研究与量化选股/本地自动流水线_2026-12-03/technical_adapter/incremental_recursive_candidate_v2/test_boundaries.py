"""Direct, upstream, and lifecycle regressions for the public cache candidate."""
from dataclasses import replace
from fractions import Fraction
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import sys
from threading import RLock
from types import ModuleType,SimpleNamespace

from candidate import Reuse,Scope,endpoint_scope,using_reuse
from test_candidate import HERE,execute,exact,make_fixture,need,reader


def expected_error(fn,reason):
    try:
        fn()
    except (ValueError,RuntimeError) as e:
        need(str(e)==reason,'WRONG_EXCEPTION '+repr(e))
    else:
        raise AssertionError('EXPECTED '+reason)


def old_candidate():
    path=HERE.parent/'incremental_recursive_candidate/candidate.py'
    data=path.read_bytes()
    need(sha256(data).hexdigest()=='6fc802dbeba6bd9f4032238a93b19b898b5e4301b9361f16b3755359938351c1',
         'OLD_CANDIDATE_PIN')
    old=ModuleType('_frozen_old_repro')
    exec(compile(data,str(path),'exec'),vars(old))
    return old


def main():
    rt,c131=reader()
    base,_,api,_,_,_=rt
    original=api.engine.runtime
    rt2,_=reader()
    api2=rt2[2]
    prices=[81.0+((i*i+3*i)%67)/8 for i in range(100)]
    with api.engine.recursive.isolated():
        repro=old_candidate().Reuse(original,api.engine.recursive.checked)
        last=repro.rsi(prices)
        short14=repro.rsi(prices[:14])
        empty=repro.rsi([])
        need(short14==0.0 and empty==last and last!=0.0,'ACTUAL_TYPED_BUFFER_REPRO')
    data=make_fixture(api2.origin,'nonflat')
    scope=Scope(700035,1,api2.origin,'snapshot','calendar','close',c131.PROFILE)
    active=api2.engine.runtime
    pre_modules=dict(active.modules)
    need(not hasattr(active,'rsi_oracle'),'FRESH_BASELINE_STATE')
    with using_reuse(api2,scope) as pool, api2.engine.recursive.isolated():
        v=pool.rsi(prices)
        need(v==last,'WARM100_OUTPUT_SAME')
        for size in (0,14):
            expected_error(lambda:pool.rsi(prices[:size]),'RSI_MINIMUM_15_CLOSES')
        first=pool.rsi(prices[:15])
        with api.engine.recursive.isolated():
            need(first==original.rsi(prices[:15]),'FIRST_15_EQUAL_NATIVE')
        need(pool.counts['rsi_builds']==pool.counts['rsi_hits']==1,'EXACT_N15_CACHE_INDEX')
        expected_error(lambda:pool.require_scope(replace(scope,native=2)),'RECURSIVE_NUMERIC_SCOPE_CHANGED')
        expected_error(lambda:pool.require_scope(replace(scope,role='closeadj')),'RECURSIVE_NUMERIC_SCOPE_CHANGED')
        expected_error(lambda:pool.require_scope(replace(scope,profile='other')),'RECURSIVE_NUMERIC_SCOPE_CHANGED')
        expected_error(lambda:pool.ht(prices,'HT',('SHARADAR:2','snapshot','calendar',0,99)),
                       'RECURSIVE_NUMERIC_ENDPOINT_KEY')
        # Different Fractions collapse to the same binary64 yet remain distinct.
        a,b=Fraction(2**54),Fraction(2**54+1)
        need(float(a)==float(b) and pool.get(('fraction',),[a],lambda:1)==1
            and pool.get(('fraction',),[b],lambda:2)==2 and pool.counts['fraction_uncached_non_float']==2,
            'NON_FLOAT_EXACT_INPUTS_NEVER_ALIAS')
    need(active.modules==pre_modules and not hasattr(active,'rsi_oracle')
         and all(k not in vars(active) for k in ('ht','stc','rsi')),'BASE_RUNTIME_RESTORED_WITHOUT_ORACLE_STATE')
    with using_reuse(api2,scope) as pool, api2.engine.recursive.isolated():
        for kind,n,start,lookback in (('HT',64,37,63),('MAMA',33,12,32)):
            k=('SHARADAR:700035','snapshot','calendar',0)
            pool.ht([100.0]*100,kind,k+(99,))
            expected_error(lambda:pool.ht([100.0]*(n-1),kind,k+(n-2,)),'HT_MINIMUM_OR_KIND')
            z=pool.ht([100.0]*n,kind,k+(n-1,))
            need(z['start']==start and z['lookback']==lookback and len(z['states'])==n-start
                 and len(z['outputs'])==1 and z['states'][-1]['ordinal']==z['outputs'][-1]['ordinal']==n-1,
                 'EXACT_HT_STATE_LEN_AND_LAST_ORDINAL')
    # Directly exercise the actual frozen C131 path, including no observations,
    # the 14-bar warmup, first valid output at 15, and a warmed 100-bar cache.
    edge_days=[data[1][i]['date'] for i in (0,15,16,101)]
    baseline,_=execute(rt,c131,data,new=False,subset=edge_days)
    current,stats=execute(rt2,c131,data,new=True,subset=edge_days)
    eq=exact(base,baseline,current,'real_inner_rsi_library_and_formal_gate_0_14_15_100')
    rsi=[r for r in current if r['source_id']=='TALIB::RSI']
    need(len(rsi)==4 and [r['status'] for r in rsi]==['SOURCE_NULL','SOURCE_NULL','FINITE','FINITE']
         and rsi[0]['reason_codes']==['NO_NATIVE_OBSERVATION_BY_ENDPOINT']
         and rsi[1]['reason_codes']==['INSUFFICIENT_DECLARED_SEED_WARMUP']
         and [r.get('prefix_bars') for r in rsi]==[None,14,15,100]
         and stats['counters']['rsi_hits']==stats['counters']['rsi_builds']==1,
         'FORMAL_C131_BLOCKS_SHORT_BEFORE_CACHE')
    # Use the real pinned STC exporter and a structural late-failure trajectory.
    # The valid prefix is produced by the actual kernel. The failure state is
    # simulated to target the exact branching boundary of the adapter.
    try:
        with using_reuse(api2,scope) as pool, api2.engine.recursive.isolated():
            numeric=pool.rt
            kernel=numeric.named('STC_kernel')
            values=[100.0]*80
            params=dict(fast=23,slow=50,cycle=10)
            good=kernel.certified(values[:74],**params,bits=256)
            future=kernel.certified(values,**params,bits=256)
            future.update(state='RANGE_BRANCH_UNCERTIFIED',failed_output_ordinal=74,
                          unresolved_range={'lo':'-1','hi':'1','scale_power2':256},
                          outputs=good['outputs'],certificates=good['certificates'])
            k0=('SHARADAR:700035','snapshot','calendar',0)
            def trajectory(_values,**_):
                return future
            original_named=numeric.named
            numeric.named=lambda kind:SimpleNamespace(certified=trajectory) if kind=='STC_kernel' else original_named(kind)
            late=pool.stc(values,params,k0+(79,))
            prior=pool.stc(values[:74],params,k0+(73,))
            first_failed=pool.stc(values[:75],params,k0+(74,))
            independent=original_named('STC_export').endpoint(good)
            need(prior==independent and late==first_failed and late[0] is None
                 and late[2]['failed_output_ordinal']==74
                 and set(late[2])=={'certificate_status','failed_output_ordinal','unresolved_range'},'STC_ORDINAL_AND_NO_FUTURE_PROOF')
            future['state']='UNSUPPORTED_NONCERTIFIED'
            expected_error(lambda:pool.stc(values,params,k0+(79,)),'STC_UNKNOWN_TRAJECTORY_STATE')
            future['state']='RANGE_BRANCH_UNCERTIFIED'
            future['failed_output_ordinal']=7
            expected_error(lambda:pool.stc(values,params,k0+(79,)),'STC_FAILURE_BAR_ORDINAL_CONTRACT')
    finally:
        need(not hasattr(active,'rsi_oracle'),'STC_SCOPE_NO_BASE_RSI_SIDE_EFFECT')
    class DenySecond:
        def __setattr__(self,k,v):
            if k=='stc':
                raise RuntimeError('INJECTED_INSTALL_FAILURE')
            super().__setattr__(k,v)
    fake_rt=DenySecond()
    fake_api=SimpleNamespace(engine=SimpleNamespace(runtime=fake_rt,recursive=SimpleNamespace(checked=None)),
                             mod=SimpleNamespace(LOCK=RLock()))
    def install():
        with using_reuse(fake_api,scope):
            raise AssertionError('INSTALL_REACHED')
    expected_error(install,'INJECTED_INSTALL_FAILURE')
    need(not vars(fake_rt),'PARTIAL_INSTALL_ROLLBACK')
    with using_reuse(api2,scope):
        def nested():
            with using_reuse(api2,scope):
                raise AssertionError('NESTED_ENTERED')
        expected_error(nested,'RECURSIVE_REUSE_ALREADY_ACTIVE')
        later=lambda x:17.
        active.rsi=later
    need(active.rsi is later,'RESTORATION_PRESERVES_LATER_BINDING')
    del active.rsi
    actual={k:float(v) for k,v in [('old_warm100',last),('old_short14',short14),('old_empty0',empty)]}
    record=dict(pid=os.getpid(),observed_old_direct_results=actual,
                v2_rejects=[0,14],v2_first_15_equals_frozen_native=True,upstream_rsi_counts=[0,14,15,100],
                same_canonical_428=eq,scope_isolation=True,stubbed_late_stc_uses_actual_exporter=True,
                ownership_install_and_restore=True,ht_true_minimum_and_state_length=True,quote_body_reads=0,effects=False)
    with Path(sys.argv[1]).open('x') as f:
        json.dump(record,f,indent=2);f.write('\n')
    print(json.dumps(record),flush=True)


if __name__=='__main__':
    main()
