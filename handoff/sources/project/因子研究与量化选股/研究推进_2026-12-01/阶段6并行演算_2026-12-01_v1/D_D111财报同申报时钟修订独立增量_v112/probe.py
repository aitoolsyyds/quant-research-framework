"""Compare fixed D109/D111 artificial shared-provider filing ties."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import gzip
import hashlib
import json
import os
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
D111 = BASE / 'D_财报162前两月统一批次准备_v111'
D111_READY_SHA = 'bc4c48df5ceb419b58332b3cc6e7bfe031925c2b817b58e2512aac885ae5bec7'
D96_FIXTURE = BASE / 'D_财报47余额增长完整月池准备_v96' / 'test_public.py'
D96_FIXTURE_SHA = '5cc61778105bb115dae18f9761c06e2facdfb2ee4c52e201854926dc273c203f'
NATIVE = 'SHARADAR:101'
FILING = date(2010,3,2)
REPORT = ('ARQ',date(2009,11,30))
ORD = 'parquet_physical_ordinal'


def pin(path, sha=None):
    raw = path.read_bytes()
    d = dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    assert sha is None or d['sha256']==sha
    return d,raw


def module(path,source,name):
    m=ModuleType(name)
    m.__file__=str(path)
    exec(compile(source,str(path),'exec'),vars(m))
    return m


def materialize(old, runtime, root):
    fp,source=pin(D96_FIXTURE,D96_FIXTURE_SHA)
    sys.modules['balance']=SimpleNamespace(setup=lambda:None)
    try:
        m=module(D96_FIXTURE,source,'_d112_typed_fixture')
    finally:
        sys.modules.pop('balance')
    fields=runtime.plan['numeric_fields']

    def calendar():
        d=date(1997,12,31)
        output={}
        while d<=date(2011,4,1):
            if d.weekday()<5:
                output[d]=datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
            d+=timedelta(days=1)
        return output

    def numbers(mult):
        amounts={f:Decimal(i+9)*mult for i,f in enumerate(fields)}
        amounts.update(assets=Decimal(100)*mult,cashneq=Decimal(20)*mult,assetsc=Decimal(70)*mult)
        return amounts

    def reports(_):
        for y in range(2002,2010):
            values=numbers(Decimal(y-2000))
            yield 'ARY',date(y,6,30),date(y,8,2),f'{y}-FY',values,set()
            for q,(mo,d) in enumerate(((2,28),(5,31),(8,31),(11,30)),1):
                report=date(y,mo,d)
                yield 'ARQ',report,report+timedelta(days=30),f'{y}-Q{q}',values,set()
        for cash in (90,130,170):
            yield 'ARQ',REPORT[1],FILING,'2009-Q4',dict(numbers(Decimal(9)),cashneq=Decimal(cash)),set()

    factory=runtime.provider.d92.clone(m.materialize,calendar=calendar,reports=reports)
    fixture=SimpleNamespace(plan=runtime.plan,d92=runtime.provider.d92)
    plans=factory(fixture,root/'full_fixture','same_filing')
    part,=plans['prepared_reads']['parts']
    tables={k:pq.read_table(v['path']) for k,v in part['files'].items() if k!='report_context'}
    with gzip.open(part['files']['report_context']['path'],'rt') as f:
        context=[json.loads(line) for line in f]
    tie=[i for i,f in enumerate(tables['facts'].to_pylist()) if f['date']==FILING]
    assert len(tie)==3 and tie==list(range(len(context)-3,len(context)))
    partitions=[]
    for j,rows in enumerate((list(range(tie[0]))+[tie[0]],tie[1:])):
        out=root/f'part{j}'
        out.mkdir()
        name=f'ARTIFICIAL_TIE_PART{j}'
        pins={}
        for k,tab in tables.items():
            p=out/(k+'.parquet')
            pq.write_table(tab.take(pa.array(rows,type=pa.int64())),p)
            pins[k]=pin(p)[0]
        p=out/'report_context.jsonl.gz'
        evidence=[dict(context[i],source_key_locator=dict(context[i]['source_key_locator'],part_id=name)) for i in rows]
        p.write_bytes(gzip.compress(b''.join(runtime.provider.d92.jsonline(z) for z in evidence),mtime=0))
        pins['report_context']=pin(p)[0]
        partitions.append(dict(part_id=name,rows=len(rows),files=pins))
    return plans,partitions,tie,fp


def cell(rt,plan,view):
    k=rt.stack
    rows=view.reports[NATIVE][REPORT]
    return k.native.visible_field(rows,'cashneq',k.d51.base.UNIT_FIELDS,
        datetime.fromisoformat(plan['decision_at']),k.d51.select_with_clearance)


def used_ties(row,ties):
    return [x['parquet_physical_ordinal'] for ref in row['used']
            if ref.get('field')=='cashneq'
            for x in ref['source_ref'].get('used_versions',[])
            if x['parquet_physical_ordinal'] in ties]


def main(out):
    out.mkdir()
    d111_ready,raw=pin(D111/'CODE_READY.json',D111_READY_SHA)
    ctrl=json.loads(raw)
    desc=ctrl['manifest']
    _,raw=pin(Path(desc['path']),desc['sha256'])
    batch_desc=json.loads(raw)['members']['batch.py']
    actual,raw=pin(Path(batch_desc['path']),batch_desc['sha256'])
    assert actual==batch_desc
    b=module(Path(batch_desc['path']),raw,'_d112_frozen_D111')
    old,rt,_,_=b.setup()
    real_paths={p['path'] for p in rt.pins}
    attempts=[]
    def aud(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in real_paths:
            attempts.append(os.fsdecode(args[0]))
            raise RuntimeError('D112_NO_REAL_PREPARED')
    sys.addaudithook(aud)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    template,parts,ties,fixture=materialize(old,rt,out)
    d92=rt.provider.d92
    checks=[]
    def check(ok,label):
        assert ok,label
        checks.append(label)
    def reader(p):
        pins=old.prepared_pins(p)
        return d92.PreparedReader(pins,lambda _:None,sum(x['bytes'] for x in pins))
    def bundle(p):
        return {r['source_id']:r for r in p}
    runs={}
    for order in ((0,1),(1,0)):
        mode=''.join(map(str,order))
        common=dict(template,targets=[NATIVE],expected_keys=162,
             prepared_reads=dict(parts=[parts[i] for i in order]))
        periods=dict(early=dict(common,period='201002',decision_at='2010-03-01T21:00:01+00:00'),
             late=dict(common,period='201003',decision_at='2010-04-01T20:00:01+00:00'))
        one=reader(common)
        union=b.prepare(old,rt,periods,one,'ARTIFICIAL')
        check(len(one.seen)==9,mode+'_ONE_SHARED_READ_PREPARE')
        result={}
        for phase,p in periods.items():
            scope=b.month_view(old,p,union,NATIVE)
            single=old.prepare(rt,p,reader(p),'ARTIFICIAL',1<<30)
            r=bundle(old.calculate_native(rt,p,scope,'ARTIFICIAL',NATIVE))
            want=bundle(old.calculate_native(rt,p,single,'ARTIFICIAL',NATIVE))
            check(len(r)==len(want)==162 and all(d92.jsonline(r[k])==d92.jsonline(want[k]) for k in r),
                  mode+'_'+phase+'_ALL_162_COMPLETE_ORDERED_ROWS_EQUAL_D109')
            c=cell(rt,p,scope)
            raw_order=[x['ordinal'] for x in scope.reports[NATIVE][REPORT] if x['ordinal'] in ties]
            result[phase]=dict(row_hash=hashlib.sha256(b''.join(d92.jsonline(row) for row in r.values())).hexdigest(),
                               state=c['state'],reason=c['reason'],clock=c['selection_clock'],
                               value=str(c['value']) if c['value'] is not None else None,
                               selector_refs=c['version_ordinals'],raw_input_tie_order=raw_order,
                               cash_at_state=r['JKP153:cash_at']['state'],
                               cash_at_value=r['JKP153:cash_at']['raw_exact'],
                               output_used_tie_versions=used_ties(r['JKP153:cash_at'],ties))
            if phase=='early':
                check(not raw_order and c['state']=='VALID' and c['value']==Decimal(180)
                      and c['reason']=='LATEST_FILING',mode+'_PRIOR_FILING_USED_BEFORE_TIE')
            else:
                check(c['state']=='HELD_UNKNOWN' and c['reason']=='AMBIGUOUS_LATEST_FILING' and c['value'] is None
                      and c['version_ordinals']==sorted(ties,key=lambda n:f'D57:{n}:cashneq')
                      and c['selection_clock']=='2010-03-03T21:00:00+00:00',
                      mode+'_SAME_FILING_SAME_CLOCK_RETAINS_ALL_TIED_EVIDENCE')
                check(r['JKP153:cash_at']['state']=='HELD' and r['JKP153:cash_at']['raw_exact'] is None
                      and sorted(set(used_ties(r['JKP153:cash_at'],ties)))==ties,
                      mode+'_OUTPUT_HELD_WITH_ALL_THREE_REPORTS')
        runs[mode]=result
    check(runs['01']['late']['raw_input_tie_order']!=runs['10']['late']['raw_input_tie_order'],
          'ARTIFICIAL_PART_ORDER_CHANGES_TIE_INPUT_ORDER')
    check(all(runs['01']['late'][k]==runs['10']['late'][k] for k in
              ('state','reason','value','clock','selector_refs','cash_at_state','cash_at_value')),
          'FINANCIAL_TIE_DECISION_AND_CANONICAL_SELECTOR_REFS_INDEPENDENT_OF_ORDER')
    check(runs['01']['late']['output_used_tie_versions']==runs['01']['late']['raw_input_tie_order'] and
          runs['10']['late']['output_used_tie_versions']==runs['10']['late']['raw_input_tie_order'],
          'FULL_OUTPUT_FOLLOWS_D109_PHYSICAL_LINEAGE_ORDER')
    check(not attempts,'ZERO_LIVE_709_PREPARED_OPENS_AND_NO_EFFECTS')
    summary=dict(status='D112_SHARED_PROVIDER_TIE_EQUIVALENCE_ARTIFICIAL_PASS',pid=os.getpid(),checks=checks,
          artificial_complete_row_comparisons=648,tie_ordinals=ties,case_results=runs,frozen_D111_ready=d111_ready,
          frozen_D111_batch=batch_desc,frozen_fixture=fixture,real_prepared_open_attempts=attempts,
          independent_carrier_C111_not_tested=True,effects=0)
    with (out/'result.json').open('x') as f:
        json.dump(summary,f,ensure_ascii=False,indent=2)
    print('D112_TIE',os.getpid(),len(checks),648,flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
