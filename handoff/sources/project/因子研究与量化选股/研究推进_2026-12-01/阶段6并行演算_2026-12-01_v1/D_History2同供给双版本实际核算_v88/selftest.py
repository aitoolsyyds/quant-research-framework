"""Actual launcher call with an ARTIFICIAL provider and a separate output child."""
import gzip
import json
import os
from pathlib import Path
from types import SimpleNamespace


def check_artificial(b):
    from execute import H, Output, strict_engine
    out = H/'public_check_v1'
    out.mkdir()
    fixture = b.mods['test_history2']
    service = SimpleNamespace(**(vars(b.service)|{'HistoryProvider':b.fixed}))
    p = fixture.fixture(b.ip,service)
    assert type(p) is b.fixed and p.roster.origin=='ARTIFICIAL'
    w = Output(out,b.original.payload,b.release['caps'],b.original.rss)
    w.json('premath_fixture.json',dict(origin='ARTIFICIAL',provider_identity=id(p),read_prepared=0))
    req=fixture.scope()
    refs={'202105':{'old_strict_artificial_reference':True}}
    engine=strict_engine(b.engine,lambda row:w.audit('strict_same_provider',row))
    def commit(arm,period,rows):
        w.close(commit=True)
        w.json(arm+'_'+period+'.json',b.original.pack_anchor(rows))
    strict,cond,account=b.dual.calculate_dual(engine,p,b.fixed,req,b.math,b.config,refs,
        lambda row:w.audit('conditional_subpool',row),commit)
    assert len(strict)==len(cond)==4 and all(q['origin']=='ARTIFICIAL' for q in strict+cond)
    seen={}
    for arm in ('strict_same_provider','conditional_subpool'):
        path=out/(arm+'_202105.reference.jsonl.gz')
        with gzip.open(path) as f:
            records=[json.loads(line) for line in f]
        needs=('STRICT_RANK_MEMBER_INPUT' if arm=='strict_same_provider' else 'RANK_MEMBER_INPUT')
        first=next(i for i,q in enumerate(records) if q['kind']=='PRE_MATH_BOUNDARY')
        assert first>0 and records[first-1]['kind']==needs
        assert sum(q['kind']=='PRE_MATH_BOUNDARY' for q in records)>=6
        seen[arm]=len(records)
    assert all(a['raw_value']==c['raw_value'] and a['value_status']==c['value_status']
               for a,c in zip(strict,cond,strict=True))
    w.json('selftest.json',dict(status='D88_LAUNCHER_ACTUAL_ARTIFICIAL_ONLY_PASS',pid=os.getpid(),
             arms=seen,artificial_rows=8,prepared_read_opens=0,code_bootstrap_bytes=b.bootstrap))
    print('D88_PUBLIC_PASS',os.getpid(),seen,flush=True)
