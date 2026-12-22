"""Check transitive call boundaries and replay existing A98 synthetic checkpoints."""
import ast
from collections import Counter
from datetime import date, datetime, timedelta, timezone, tzinfo
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import sys

from candidate import cached_exact_str_aware

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
A92=NUM/'A_MONTH61通用富缓存与空历史修复_v92'
A98=NUM/'A_MONTH61首波35与44生产准备_v98'
CTL=HERE.parents[2]/'中控/新中控接手_2026-12-01'


def pin(path,raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def checked(path,expected):
    raw=path.read_bytes()
    r=pin(path,raw)
    assert (r['sha256']==expected if type(expected) is str else r==expected),path
    return raw,r


def wire(record):
    return json.dumps(record,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def write(name,record):
    path=HERE/name
    raw=wire(record)+b'\n'
    with path.open('xb') as f:f.write(raw)
    return pin(path,raw)


def audit_consumers():
    top={
       NUM/'B_准备上下文完整性修复_v49/component_reuse.py':'3fef45306274782b3b512b25c05bf22f23879f5b1cf9c82f1df14cc0926b296d',
       NUM/'A_MONTH61空历史单位修复_v89/scoped_a89.py':'fc4bf46ccd65c524e96ece742b66bf0f1576505af63f18ec1404a520d7080464',
       NUM/'B_正式供给采用与参考准备_v52/kernel_binding.py':'38d74e52ca063db01b39d2d85afceed4d90051adc5c65d495c4ebc52d93df4bb',
       NUM/'A_MONTH61空历史单位修复_v89/supply_a89.py':'d7ca7c5972b3a8fa95a07a76232c006be14ecb91878dceb1c4fe158eb26258dc',
    }
    raw,registry=checked(NUM/'B_准备上下文完整性修复_v49/public_pins.json','26d013aa7db3636acb3481a2a617e97564b1e69d7cc6468c1557cf3d9ec334ea')
    top.update({Path(p['path']):p for p in json.loads(raw).values() if p['path'].endswith('.py')})
    evidence=[]
    for path,expected in top.items():
        body,ref=checked(path,expected)
        tree=ast.parse(body)
        by_parent={child:parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
        uses=[]
        for node in ast.walk(tree):
            if not isinstance(node,ast.Name) or node.id!='aware' or not isinstance(node.ctx,ast.Load):
                continue
            parent=by_parent[node]
            if isinstance(parent,ast.Call) and parent.func is node:
                consumer=by_parent[parent]
                identity=(isinstance(consumer,ast.Compare) and any(isinstance(o,(ast.Is,ast.IsNot)) for o in consumer.ops))
                assert not identity,(path,node.lineno)
                # A directly returned or assigned particular identity would need
                # a separate flow audit; the bound sites are compares or validators.
                uses.append(dict(line=node.lineno,kind=type(consumer).__name__,expression=ast.unparse(consumer)[:200]))
            elif isinstance(parent,ast.keyword) and parent.arg=='key':
                call=by_parent[parent]
                assert isinstance(call,ast.Call)
                uses.append(dict(line=node.lineno,kind='ORDER_KEY',expression=ast.unparse(call)[:200]))
            else:
                uses.append(dict(line=node.lineno,kind='BINDING_OR_SEPARATE_CLOCK',expression=ast.unparse(parent)[:200]))
        evidence.append(dict(file=ref,aware_uses=uses))
    receipt=checked(CTL/'公共时钟解析缓存_Claude审查中控收回_v1.json',
        'a500a1d82d9242fd9b8d09dc14832fa8577bfabe3080546f3ca522d3d14e5657')[1]
    native=checked(CTL/'公共时钟解析缓存_Claude只读审查原生结果_v1.json',
        'bff10157747da3d7d408082a3348b4adee0aa76ade421f1a195a50673c97baa9')[1]
    return dict(scope='A92 dynamic bindings only. Component registry .py sources inspected; unrelated C45 and RF/B52 clocks remain untouched.',
        independent_two_file_review=receipt,native_subscription_record=native,registry=registry,sources=evidence,
        downstream_source_review=[
            'A89 scoped feature, constructor, row validation and schedules consume returned value comparisons only.',
            'A89 build_month_inputs and C45 emit use aware as max ordering key and keep the original input timestamp string.',
            'A89 reference loop discards the returned value after validation; its separate RF clock is untouched.',
            'C45 emit is extracted with the B49 namespace. Its standalone aware() implementation and C45 legacy add() are not the patched bindings.',
            'A92 dynamic bootstrap has two relevant identities: runtime scoped module aware and the extracted C45 methods dictionary aware.',
            'No applicable returned datetime or tzinfo identity comparisons observed on these two consumers.',
            'Returning the same parsed instance for repeated exact nonzero offsets deliberately changes identity; this candidate is scoped to value consumers only.',
            'Whole application or other callers are not certified.'])


def artificial_contract(original,candidate):
    counts={}
    def same(fn,x):
        def call(f):
            try:return ('value',fn(f(x)))
            except (TypeError,ValueError,OverflowError) as e:return ('exception',type(e),e.args)
        a,b=call(original),call(candidate)
        assert a==b,(x,a,b)
        return b
    snapshot=lambda x:(x.isoformat(),x.utcoffset(),x.fold,type(x))
    utc='2020-02-29T12:15:00Z'
    assert same(snapshot,utc)[0]=='value'
    assert candidate(utc) is candidate(utc)
    counts['exact_string_repeat_and_cache_hit']=True
    for s in ('2000-01-01T12:00:00+05:30:28.150001','2000-01-01T12:00:00-03:12:09.321456'):
        assert same(snapshot,s)[0]=='value'
    counts['second_and_fractional_offset_precision']=True
    spellings=['2020-02-29T12:15:00+00:00','2020-02-29 12:15:00Z','2020-02-29T17:45:00+05:30']
    for s in spellings:
        same(snapshot,s)
        assert candidate(s)==candidate(utc)
    counts['same_instant_distinct_original_spellings']=True
    bad=('2020-01-01T12:00:00','2020-02-30T00:00:00Z','','not-a-date')
    for s in bad:
        assert same(snapshot,s)[0]=='exception'
    counts['invalid_and_naive_exception_type_and_args']=True
    before=candidate.cache_info()
    for _ in range(2):same(snapshot,'another invalid clock')
    after=candidate.cache_info()
    assert after.misses-before.misses==2 and after.currsize==before.currsize
    counts['no_exception_memoization']=True
    for value in (None,1,b'2020-01-01T00:00:00Z',date(2020,1,1),datetime(2020,1,1)):
        assert same(snapshot,value)[0]=='exception'
    counts['unsupported_non_string_or_naive_datetime']=True
    class NoHash(str):
        def __hash__(self):raise AssertionError('subclass must bypass cache')
        def __eq__(self,other):raise AssertionError('subclass must bypass comparison')
    before=candidate.cache_info()
    assert same(snapshot,NoHash(utc))[0]=='value'
    assert candidate.cache_info()==before
    counts['str_subclass_with_observable_hash_and_equality_bypasses']=True
    class Mutable(tzinfo):
        minutes=0
        def utcoffset(self,dt):return timedelta(minutes=self.minutes)
    zone=Mutable()
    dt=datetime(2020,2,29,tzinfo=zone,fold=1)
    assert candidate(dt) is dt and candidate(dt).tzinfo is zone
    same(snapshot,dt)
    zone.minutes=63
    assert same(snapshot,dt)[1][1]==timedelta(minutes=63)
    counts['mutable_tzinfo_and_fold_identity_bypass']=True
    class DateTimeChild(datetime):
        __hash__=None
    child=DateTimeChild(2020,1,1,tzinfo=timezone.utc)
    assert candidate(child) is child
    counts['unhashable_datetime_subclass_bypass']=True
    for s in ('0001-01-01T00:00:00+23:59','9999-12-31T23:59:59-23:59'):
        same(snapshot,s)
        assert same(lambda v:v.astimezone(timezone.utc),s)[1] is OverflowError
    counts['minimum_and_maximum_year_and_overflow']=True
    candidate.cache_clear()
    values=[(datetime(2020,1,1,tzinfo=timezone.utc)+timedelta(seconds=i)).isoformat() for i in range(16385)]
    for s in values:same(snapshot,s)
    before=candidate.cache_info()
    assert before.maxsize==before.currsize==16384
    same(snapshot,values[0])
    assert candidate.cache_info().misses==before.misses+1 and candidate.cache_info().currsize==16384
    counts['bounded_lru_eviction_and_reparse']=True
    assert len(counts)==11
    return counts


def verify_checkpoints():
    checked(A92/'thinrunner.py','4e39198506adacf66ea945973693a0ad55b7d73d42b116a669a4ce835169e0d5')
    sys.path.insert(0,str(A92))
    import thinrunner as r
    import artificial_fixture as fixture
    r.pa.set_cpu_count(2);r.pa.set_io_thread_count(2)
    rx=r.Inputs()
    _,carrier,projection,_,_,rich=r.frozen_context(rx)
    old=r.calculation_engine(rx,r.CALC_ART)
    new=r.calculation_engine(rx,r.CALC_ART)
    base=new.mod.aware
    assert new.api.code.month_methods['aware'] is base
    fast=cached_exact_str_aware(base)
    cases=artificial_contract(base,fast)
    fast.cache_clear()
    new.mod.aware=fast
    new.api.code.month_methods['aware']=fast
    fixtures={}
    inputs={}
    for b,y,expected in (
      (35,2019,'c612894405e6b71f7d5876c9f76c3801360ac73088d004489d12cba9f96f2a73'),
      (44,2020,'deec0f82ba1b94a5c8a2cb57a06e935ea946c5cac07829006f2fa25058ec4896')):
        root=A98/'synthetic'/f'bucket_{b}'
        raw,ref=checked(root/'synthetic_input/input.json',expected)
        current=json.loads(raw)
        for item in current['files'].values():
            f=Path(item['path'])
            assert f.resolve()==f and f.parent==root/'synthetic_input'
            fixtures[f]=item
        inputs[b]=(root,y,ref)
    opened=Counter()
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
        path=Path(os.fsdecode(args[0])).absolute()
        if path.suffix.lower() in {'.parquet','.zip','.gz','.csv'}:
            assert path in fixtures,path
            opened[path]+=1
    sys.addaudithook(audit)
    reports=[]
    totals=Counter()
    def unchanged(*args,**kwargs):
        raise AssertionError('Owned A98 checkpoint may not be rewritten')
    def compare(args):
        baseline=list(old.calculate(*args))
        candidate=list(new.calculate(*args))
        assert len(baseline)==len(candidate)>0
        def ordered_dependencies(row):
            direct=row['dependency_locators']
            return (list(direct.items()) if type(direct) is dict else direct,
                    list(row['physical_month_dependencies'].items()))
        for p,q in zip(baseline,candidate,strict=True):
            assert wire(p)==wire(q) and ordered_dependencies(p)==ordered_dependencies(q)
            a,b=p['raw_value'],q['raw_value']
            assert a is b is None or type(a) is type(b) is float and struct.pack('!d',a)==struct.pack('!d',b)
        totals.update(x['state'] for x in baseline)
        return dict(rows=len(baseline),ordered_full_field_sha256=sha256(b''.join(wire(row)+b'\n' for row in baseline)).hexdigest(),
                    ordered_dependencies_sha256=sha256(wire([ordered_dependencies(row) for row in baseline])).hexdigest())
    for b,(root,y,ref) in inputs.items():
        plan,cache,ss,rf,_,ns,_=fixture.packet(root,rx,carrier,projection,rich,old,r.PreparedCache,b,y,unchanged,unchanged)
        scope=plan['exact_scope']
        main,secondary=scope['native_ids']
        prefix=cache.native(main,scope['scheduled_clocks'][f'{y}12']['observation_endpoint'])
        second=cache.native(secondary,scope['scheduled_clocks'][f'{y}12']['observation_endpoint'])
        try:
            selected=[
                ('observed',main,prefix,[r.concrete_target(scope,main,f'{y}{m}') for m in ('03','09')]),
                ('mixed_quality',secondary,second,[r.concrete_target(scope,secondary,f'{y}{m}') for m in ('07','09')]),
                ('source_absent',main,prefix.slice(0,0),[r.concrete_target(scope,main,f'{y}09')])]
            for kind,native,table,targets in selected:
                reports.append(dict(bucket=b,kind=kind,checkpoint=ref,**compare((native,table,ss,rf,ns,targets,'a'*64))))
            # Check the gate itself still rejects an early modeled target.
            good=r.concrete_target(scope,main,f'{y}09')
            wrong=dict(good,score_at='2000-01-01T00:00:00Z')
            exceptions=[]
            for engine in (old,new):
                try:list(engine.calculate(main,prefix,ss,rf,ns,[wrong],'a'*64))
                except ValueError as ex:exceptions.append((type(ex),ex.args))
            assert len(exceptions)==2 and exceptions[0]==exceptions[1]
        finally:
            cache.close()
    assert sum(totals.values())==610 and totals['FINITE']>0 and totals['SOURCE_NULL']>0
    assert set(opened)==set(fixtures) and all(x==1 for x in opened.values())
    info=fast.cache_info()
    assert info.hits>0 and info.currsize<=16384
    return dict(status='PASS_SCOPED_SYNTHETIC_EQUALITY',pid=os.getpid(),artificial_categories=cases,
       checkpoints=reports,canonical_row_count=sum(totals.values()),states=dict(totals),
       clock_cache_info=info._asdict(),original_clock_gate_rejection_match=True,
       owned_synthetic_open_counts={str(k):v for k,v in opened.items()},
       actual_prepared_body_opens=0,actual_raw_body_opens=0,actual_factor_runs=0,
       effect_calls=0,synthetic_scope_only=True,whole_run_speedup_measured=False)


if __name__=='__main__':
    review=write('consumer_audit.json',audit_consumers())
    run=write('verification.json',verify_checkpoints())
    print(json.dumps(dict(consumer_audit=review,verification=run),ensure_ascii=False))
