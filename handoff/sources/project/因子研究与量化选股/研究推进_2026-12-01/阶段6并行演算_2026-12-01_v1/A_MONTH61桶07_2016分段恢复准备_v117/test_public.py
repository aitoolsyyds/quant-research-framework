"""Public split-loop and old-prefix verification using only the frozen ART fixture."""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
import json
import os
import sys

import recover as s

HERE=s.HERE
plan=json.loads((HERE/'recovery_plan.json').read_bytes())
assert sha256((HERE/'recovery_plan.json').read_bytes()).hexdigest()==s.PLAN_SHA
p=Path(plan['frozen_a92']['path'])
fixture=p.parent/'run_artificial_00_2010_v2'
art_calls=[]
read_objects=[]


def load_module(name, src, expected):
    raw=src.read_bytes()
    assert sha256(raw).hexdigest()==expected,(src,expected)
    m=ModuleType(name)
    m.__file__=str(src)
    exec(compile(raw,str(src),'exec'),vars(m))
    return m


def reject(fn, token):
    try:
        fn()
    except ValueError as exc:
        assert token in str(exc),str(exc)
        return token
    raise AssertionError(f'Accepted {token}')


with TemporaryDirectory(dir=HERE,prefix='public_artificial_') as temp:
    td=Path(temp).resolve()
    def guard(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            x=Path(os.fsdecode(args[0]))
            if x.suffix in {'.parquet','.arrow','.gz','.csv','.npz','.zip'}:
                assert x.is_relative_to(fixture) or x.is_relative_to(td),x
                if not args[2]&(os.O_CREAT|os.O_WRONLY|os.O_RDWR):
                    read_objects.append(str(x))
    sys.addaudithook(guard)
    sys.path.insert(0,str(p.parent))
    m=load_module('_a117_test_frozen_a92',p,plan['frozen_a92']['sha256'])
    base=load_module('_a117_test_frozen_a108',s.A108,'c752b614a250f6f0306eec9be54ed15ff780d64140d26ff9170a7a8cc7f29767')
    art_fixture=p.parent/'artificial_fixture.py'
    fixture_code=sha256(art_fixture.read_bytes()).hexdigest()
    art=load_module('_a117_test_fixture',art_fixture,fixture_code)
    m.H=td
    rx=m.Inputs()
    _,c,projection,_,_,schema=m.frozen_context(rx)
    engine=m.calculation_engine(rx,m.CALC_ART)
    supplied,cache,sessions,refs,geometry,ns,parent=art.packet(
        fixture,rx,c,projection,schema,engine,m.PreparedCache,0,2010,m.save,m.persist)
    try:
        known=json.loads((fixture/'baseline/H1_01/commit.json').read_bytes())
        other=json.loads((fixture/'baseline/H2_01/commit.json').read_bytes())
        assert known['result_origin']==other['result_origin']==m.CALC_ART
        assert known['identity']==other['identity'] and known['keys']+other['keys']==1220
        binary={Path(r['path']):r for r in (*known['files'].values(),*known['coordinate_pins'])}
        markers={Path(r['path']).with_suffix('.json'):r
                 for r in known['coordinate_pins']}
        assert all(json.loads(marker.read_bytes())==r for marker,r in markers.items())
        fresh=td/'run_public_segment'
        seed=base.stage_prefix(dict(original_run=str(fixture),fresh_run=str(fresh),
              original_wire_identity=known['identity'],known_prefix_keys=known['keys']),
              ({'H1_01':known},binary,markers),{'origin':'ARTIFICIAL','allow_real':False})
        tests=[reject(lambda:s.plan_view(supplied,{'H3_01'}),'A117_OUT_OF_SCOPE_SEGMENT'),
               reject(lambda:s.attach_segment(m,supplied,{'H1_01'},'H1_01'),
                      'A117_EXISTING_PART_WOULD_RECOMPUTE')]
        original_calc=engine.calculate
        def traced(native, context, dates, public, namespace, targets, identity):
            art_calls.append((native,len(targets)))
            return original_calc(native,context,dates,public,namespace,targets,identity)
        engine.calculate=traced
        parent['fixture_code']=fixture_code
        s.attach_segment(m,supplied,{'H1_01'},'H2_01')
        tests.append(reject(lambda:m.run_phase(fresh,'H1',rx,engine,supplied,cache,sessions,refs,geometry,ns,parent,{}),
                     'A117_FULL_SCOPE_OR_PHASE_DRIFT'))
        result=m.run_phase(fresh,'baseline',rx,engine,supplied,cache,sessions,refs,geometry,ns,parent,{})
        regenerated=json.loads((fresh/'baseline/H2_01/commit.json').read_bytes())
        assert result['counts']['skipped_existing_keys']==known['keys']
        assert result['counts']['new_keys']==other['keys']
        assert result['counts']['engine_native_calls']==len(art_calls)
        assert result['identity']==known['identity']==regenerated['identity']
        assert (regenerated['key_sha256'],regenerated['plain_sha256'],regenerated['states']) == (
               other['key_sha256'],other['plain_sha256'],other['states'])
        assert regenerated['result_origin']==m.CALC_ART
        assert result['checkpoint_owned_read_bytes']>0
        for r in seed['rebased_copy_pins'].values():
            base.read(Path(r['path']),r)
        tests.append(reject(lambda:m.run_phase(fresh,'baseline',rx,engine,supplied,cache,sessions,refs,geometry,ns,parent,{}),
                     'A117_UNEXPECTED_COMMITTED_PARTS'))
    finally:
        cache.close()
assert len(art_calls)>0
data=dict(status='PUBLIC_ARTIFICIAL_SPLIT_REUSES_PREFIX_AND_MATCHES_FROZEN_WIRE',
          pid=os.getpid(),artificial_prior_keys=known['keys'],artificial_new_keys=other['keys'],
          artificial_calls=art_calls,artificial_new_plain_sha256=regenerated['plain_sha256'],negative_checks=tests,
          actual_market_body_reads=0,actual_prior_result_body_reads=0,actual_formula_calls=0,
          rss_measured_artificial=result['peak_rss_bytes'],effects=False)
print(json.dumps(data,sort_keys=True),flush=True)
