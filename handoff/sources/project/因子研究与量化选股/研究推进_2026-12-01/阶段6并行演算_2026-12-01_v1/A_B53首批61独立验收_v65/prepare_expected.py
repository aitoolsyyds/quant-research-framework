"""Compose and freeze independent expectations before any B53 result open."""
import ast
from collections import Counter, defaultdict
import csv
from datetime import date
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import resource
import sys
import time
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from oracle import FIELDS, MASK, MODE, RF_UNITS, Scope, canonical, month, stamp

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
BOARD = ROOT.parents[1]
B51 = ROOT/'B_首批61真实行情输入物化_v51'
B52 = ROOT/'B_正式供给采用与参考准备_v52'
B41 = ROOT/'B_MONTH56输出说明修正_v41'
C37 = ROOT/'C_参考日期RF五项共享上下文_v37'
B47 = ROOT/'B_月度47项独立审查_v1'
BHL = ROOT/'B_市场量价四项独立审查_v1'
A60 = ROOT/'A_试点网格与物理读集_v60'
SCOPE_PINS = {
    B51:'4bbad48be93231a5b6973776e14e5cf3711c97b98504524552a3eb942fc8148b',
    B52:'ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc',
    B41:'1a8817fd763a1d6bd612364cc73bff08d3e7ff0969ffe53a5202be0e7759a74c',
    C37:'0c5293afee4c4d9de07fe8a6e66f94d29cf1664de84bc29efabf0bfff21c8d85',
    B47:'4f1c489a3cb7451d79511c246a2332b26173b0c481b520104efe275670438b2f',
    BHL:'2a26fcfa52406ed7c4b90d06d9e58c4bc5e3b13a3768e0acb799394925c62c4a'
}
MIB = 2**20
CAPS = dict(cache=32*MIB, reference=301548, control=64*MIB, max_output=16*MIB, rss=1024*MIB)


def pin(path, body):
    return dict(path=str(path),bytes=len(body),sha256=sha256(body).hexdigest())


def save(path, value):
    with path.open('xb') as f:
        f.write(canonical(value)+b'\n')
        f.flush()
        os.fsync(f.fileno())


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


class Readset:
    def __init__(self):
        self.opens = {}
        self.ledger = []
        self.per_category = Counter()
        self.allowed = set()
        sys.addaudithook(self.audit)

    def audit(self,event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).absolute()
        if path.is_relative_to(BOARD) and not path.is_relative_to(HERE):
            if path not in self.allowed or args[2] & (os.O_WRONLY | os.O_CREAT | os.O_RDWR | os.O_TRUNC):
                raise PermissionError('OUTSIDE_A65_EXPLICIT_INPUTS:'+str(path))

    def read(self,path,expected,kind='control'):
        path=Path(path).resolve()
        if path in self.opens:
            raise ValueError('SOURCE_REOPEN:'+str(path))
        size=path.stat().st_size
        if self.per_category[kind]+size>CAPS[kind]:
            raise ValueError('READ_BUDGET:'+kind)
        self.allowed.add(path)
        try:
            with path.open('rb') as f:
                b=f.read(size+1)
        finally:
            self.allowed.remove(path)
        actual=pin(path,b)
        self.opens[path]=actual
        self.per_category[kind]+=len(b)
        self.ledger.append(dict(actual,role=kind,open_count=1))
        if size!=actual['bytes'] or expected is None or (
                actual['sha256']!=expected if isinstance(expected,str)
                else any(actual[k]!=expected[k] for k in ('bytes','sha256'))):
            raise ValueError('EXACT_INPUT_PIN:'+str(path))
        return b

    def manifest(self,folder,expected):
        v=json.loads(self.read(folder/'delivery_manifest.json',expected))['files']
        if type(v) is dict:
            return v
        return {r.get('relative_path') or str(Path(r['path']).relative_to(folder)):r for r in v}


def extract_oracle(reads,folder,files,names,namespace):
    data=reads.read(folder/'recompute.py',files['recompute.py'])
    tree=ast.parse(data,filename=str(folder/'recompute.py'))
    nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
    if {x.name for x in nodes}!=set(names):
        raise ValueError('INDEPENDENT_ORACLE_PINS')
    module=dict(namespace)
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(folder/'recompute.py'),'exec'),module)
    return {name:module[name] for name in names}


def parse_ff(raw,freq):
    """Only daily Mkt-RF Boolean evidence or monthly RF source percentage."""
    from fractions import Fraction
    out={}
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        member,=[n for n in z.namelist() if n.lower().endswith('.csv')]
        with z.open(member) as f:
            header=False
            for lineno,c in enumerate(csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig')),1):
                if len(c)!=5:
                    continue
                c=[v.strip() for v in c]
                if not c[0] and c[1:]==['Mkt-RF','SMB','HML','RF']:
                    header=True
                    continue
                if not header or re.fullmatch(r'[0-9]{'+('8' if freq=='daily' else '6')+'}',c[0]) is None:
                    continue
                x=c[1] if freq=='daily' else c[4]
                available=x not in {'-99.99','-999','-999.00'}
                if c[0] in out:
                    raise ValueError('DUPLICATE_PUBLIC_PERIOD')
                out[c[0]]=(member,lineno,available if freq=='daily' else Fraction(x) if available else None)
    if not out:
        raise ValueError('EMPTY_FF3_REFERENCE')
    return out


def parse_calendar(raw,start,end):
    with gzip.open(io.BytesIO(raw),'rt',encoding='utf-8',newline='') as stream:
        rows=[(r['session_date'],stamp(r['close'])) for r in csv.DictReader(stream)]
    if [d for d,_ in rows]!=sorted({d for d,_ in rows}):
        raise ValueError('NONUNIQUE_PUBLIC_SESSION')
    full=[(d,t) for d,t in rows if d>=start]
    if not full or not any(d>end for d,_ in full):
        raise ValueError('MISSING_COMPLETED_MONTH_CALENDAR')
    last=next(i for i,(d,_) in enumerate(full) if d>end)
    full=full[:last+2]
    timeline=full[:-1]
    dates=[d for d,_ in timeline]
    ready={d:n for (d,_),(_,n) in zip(timeline,full[1:])}
    ends={month(d):d for (d,_),(n,_) in zip(timeline,full[1:]) if month(d)!=month(n)}
    month_ready={m:ready[d] for m,d in ends.items()}
    return (dict(timeline),ready,ends,month_ready), dates


def make_contracts(mapping,refspec,oracle_plan):
    if any(oracle_plan['masks'][f]!=MASK[f] for f in FIELDS):
        raise ValueError('INDEPENDENT_MASK_CONTRACT_DRIFT')
    specs={}
    for source,s in mapping['sources'].items():
        if s['components']!=['raw'] or s['raw_kind']!='float64':
            raise ValueError('MONTH_KIND_SCHEMA')
        specs[source]=dict(source_version=s['source_version'],project_version=s['approved_project_version'],
                parameters=s['parameters'],unit=s['output_unit'],input_fields=s['input_role_units'])
    for s in refspec:
        b=s['binding']
        source=s['source_id']
        name=source.split(':')[-1]
        leaf={'stocks.closeadj':'VENDOR_SPLIT_DISTRIBUTION_ADJUSTED_USD_INDEX',
              'FF3_daily':'FF3_BOOL_DATE_MASK_ONLY','FF3_monthly_RF':'MONTHLY_RF_PERCENT_SAME_MONTH_DIV100_DIV21'}
        if name in {'prc_highprc_252d','ami_126d'}:
            leaf['stocks.close']='USD_PER_SNAPSHOT_SPLIT_SHARE'
        if name=='ami_126d':
            leaf['stocks.volume']='SNAPSHOT_SPLIT_SHARES'
        specs[source]=dict(source_version=s['source_version'],project_version=b['project_version'],
            parameters=b['parameters'],unit=RF_UNITS[name],input_fields=leaf,input_basis=b['input_basis'])
    if len(specs)!=61:
        raise ValueError('SOURCES_61')
    return specs


def columns(table, selected, calendar, descriptor):
    _,ready,_,_=calendar
    ordinals=set()
    all_rows=defaultdict(dict)
    file=descriptor['source']
    prefix=descriptor['source_row_group_prefix']
    checks=Counter()
    for batch in table.to_batches(max_chunksize=4096):
        for r in batch.to_pylist():
            o,rg,off = (r[k] for k in ('parquet_physical_ordinal','source_row_group','source_row_offset'))
            pid,d = r['native_security_id'],r['date'].isoformat()
            t=r['assumed_available_at']
            assert pid in selected and d in ready and d not in all_rows[pid] and r['security_id']==f'SHARADAR:{pid}'
            assert (r['source_snapshot_id'],r['source_file_id'])==(file['source_snapshot_id'],file['source_file_id'])
            assert r['native_key_state']=='EXACT_SNAPSHOT_JOIN' and r['availability_model_id']==MODE
            assert r['unit_version']==descriptor['unit_version'] and r['ordinary_observation_ready'] is None
            assert r['published_at'] is r['available_at'] is None
            assert o not in ordinals and o==r['source_row_id']==prefix[rg]+off and off>=0 and (o<(prefix[rg+1] if rg+1<len(prefix) else file['source_rows']))
            assert t is None or (t.utcoffset() is not None and t>=ready[d])
            ordinals.add(o)
            for field in FIELDS:
                assert r[field+'_purpose_quality_ready'] is (r['field_issue_mask']&MASK[field]==0)
                x=r[field]
                assert r[field+'_domain_ready'] is (None if x is None else __import__('math').isfinite(x) and (x>=0 if field=='volume' else x>0))
                checks['role_quality']+=1
            all_rows[pid][d]=dict(rg=rg,offset=off,ordinal=o,clock=t,mask=r['field_issue_mask'],
                                  **{f:r[f] for f in FIELDS})
            checks['identity_time_locator']+=1
    assert len(ordinals)==46114 and set(all_rows)==selected
    return all_rows,checks


def selfcheck(oracles):
    from fractions import Fraction as F
    from datetime import datetime, timezone
    from oracle import raw_state, sample_var, nonconstant
    assert F('0.42')/2100 == F(1,5000)
    assert raw_state(0.0)=='FINITE' and raw_state(None)=='SOURCE_NULL'
    assert sample_var([F(1),F(2),F(3)])==1
    assert not nonconstant([F(0)]*20)
    assert oracles['jkp_spec']('JKP153:ret_3_1')['minimum_count']==4
    assert len(oracles['osap_spec']('OSAP:2026.10:MomSeason16YrPlus')['lags'])==5
    assert stamp('2020-01-01T18:00-05:00')==datetime(2020,1,1,23,tzinfo=timezone.utc)


def main():
    start=time.monotonic()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    reader=Readset()
    read=reader.read
    cats=reader.per_category
    caches={}
    stage='prebody'
    try:
        reg={p:reader.manifest(p,v) for p,v in SCOPE_PINS.items()}
        def j(folder,name):
            return json.loads(read(folder/name,reg[folder][name]))
        b52=j(B52,'prepared_binding.json')
        scope=j(B52,'expected_real_scope.json')
        manifest51=j(B51,'prepared_input_v1/input_manifest.json')
        pins=j(B52,'bindings.json')
        plan_pin=pins['a60_first61_exact_price_readset.json']
        assert Path(plan_pin['path'])==A60/'first61_exact_price_readset.json'
        plan=json.loads(read(Path(plan_pin['path']),plan_pin))
        descriptor_pin=pins['descriptor']
        assert Path(descriptor_pin['path'])==ROOT.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json'
        descriptor=json.loads(read(Path(descriptor_pin['path']),descriptor_pin))
        # Public semantic plan pin comes from B41 metadata's manifest-bound approved evidence.
        ownmeta=j(B41,'metadata_mapping.json')
        public_plan=ROOT/'C_REAL月窗与市场56共享接入_v45/plan.json'
        plan2=next(x for x in ownmeta['approved_evidence'] if Path(x['path'])==public_plan)
        contracts=make_contracts(ownmeta,j(C37,'five_specs.json'),json.loads(read(public_plan,plan2)))
        from fractions import Fraction as F
        from decimal import Decimal as D, localcontext
        import math
        names=['jkp_spec','jkp_answer','osap_spec','osap_answer']
        oracles=extract_oracle(reader,B47,reg[B47],names,dict(F=F,re=re))
        oracles.update(extract_oracle(reader,BHL,reg[BHL],['dec','independent_hl'],
                            dict(F=F,D=D,localcontext=localcontext,math=math)))
        selfcheck(oracles)
        declared={(s,i,p,'raw') for q in plan['samples'] for s in plan['first_sources']
                         for i in q['native_ids'] for p in [q['period_id']]}
        extra=plan['extra_regression']
        declared.update((s,extra['native_id'],extra['period_id'],'raw') for s in extra['source_ids'])
        assert len(declared)==987 and len(scope['keys'])==987 and declared=={tuple(x) for x in scope['keys']}
        assert set(contracts)==set(plan['first_sources'])
        print(json.dumps(dict(stage='A65_CONTROL_PREFLIGHT',pid=os.getpid(),keys=len(declared),numeric_opens=0)),flush=True)
        refpins={Path(x['path']).name:x for x in b52['reference_bytes_source_pins']}
        refs={}
        for name,p in refpins.items():
            rel='public_reference_buffers/'+name
            assert all(reg[B52][rel][k]==p[k] for k in ('bytes','sha256'))
            refs[name]=read(B52/rel,p,'reference')
        assert cats['reference']==301548
        daybuf=next(v for k,v in refs.items() if '_daily_' in k)
        monthbuf=next(v for k,v in refs.items() if '_daily_' not in k and k.endswith('.zip'))
        ar=(parse_ff(daybuf,'daily'),parse_ff(monthbuf,'monthly'))
        start_day,end_day=plan['input_range']
        calendar,dates=parse_calendar(next(v for k,v in refs.items() if k.endswith('.gz')),start_day,end_day)
        for period,q in scope['schedules'].items():
            ep=q['observation_endpoint']
            assert calendar[2][month(ep)]==ep and calendar[1][ep]==stamp(q['score_at'])
        selected={i for _,i,_,_ in declared}
        p=b52['input_value_store']
        path=Path(p['path'])
        assert path==B51/'prepared_input_v1/observed_prices.parquet'
        assert all(reg[B51]['prepared_input_v1/observed_prices.parquet'][k]==p[k]==manifest51['parquet'][k] for k in ('bytes','sha256'))
        stage='exact_cache'
        raw=read(path,p,'cache')
        table=pq.read_table(pa.BufferReader(raw),use_threads=False)
        assert table.num_rows==46114 and table.nbytes==manifest51['selected_arrow_nbytes'] and len(raw)+table.nbytes<=CAPS['cache']
        decoded=dict(rows=table.num_rows,arrow_bytes=table.nbytes,encoded_plus_arrow=len(raw)+table.nbytes,decode_calls=1)
        observations,checks=columns(table,selected,calendar,descriptor)
        del raw,table
        # One compact local checkpoint permits recovery without another B51 or B52 open.
        checkpoint=HERE/'owned_input_checkpoint.json.gz'
        stage='owned_checkpoint'
        with checkpoint.open('xb') as f:
            as_json={str(i):{d:dict(r,clock=r['clock'].isoformat() if r['clock'] else None)
                                     for d,r in rr.items()} for i,rr in observations.items()}
            owned=dict(observations=as_json,keys=sorted(declared),schedules=scope['schedules'],contracts=contracts,
                     calendar_dates=dates,close={d:t.isoformat() for d,t in calendar[0].items()},
                     ready={d:t.isoformat() for d,t in calendar[1].items()},ends=calendar[2],
                     month_ready={m:t.isoformat() for m,t in calendar[3].items()},
                     ff3={k:r for k,r in ar[0].items() if k[:4]>='1997' and k[:4]<='2025'},
                     rf={k:[r[0],r[1],str(r[2]) if r[2] is not None else None]
                              for k,r in ar[1].items() if k[:4]>='1997' and k[:4]<='2025'},
                     source_pins=reader.ledger, checks=dict(checks),decode=decoded)
            with gzip.GzipFile(fileobj=f,filename='',mtime=0,compresslevel=5) as z:
                z.write(canonical(owned))
            f.flush()
            os.fsync(f.fileno())
        del owned,as_json
        stage='expected'
        build_expected(observations,declared,scope['schedules'],contracts,calendar,dates,ar,oracles,start)
        assert rss()<=CAPS['rss']
        led=dict(stage='COMPLETE',pid=os.getpid(),source_opens=reader.ledger,source_bytes=dict(cats),
                   decoded=decoded,input_checks=dict(checks),candidate_result_opens=0,
                   prior_factor_result_opens=0,raw_typed_bucket_opens=0,labels=0,effects=0,threads=2,
                   peak_rss_bytes=rss(),attempt_exit=0,owned_checkpoint=pin(checkpoint,checkpoint.read_bytes()))
        save(HERE/'input_read_ledger.json',led)
        frozen_names=['oracle.py','prepare_expected.py','expected_rows.jsonl.gz','expected_summary.json','input_read_ledger.json','owned_input_checkpoint.json.gz']
        frozen=[pin(HERE/n,(HERE/n).read_bytes()) for n in frozen_names]
        assert sum(x['bytes'] for x in frozen)<CAPS['max_output']
        save(HERE/'EXPECTED_READY.json',dict(status='A65_EXPECTATIONS_FROZEN_BEFORE_B53_BODY_OPEN',files=frozen,
               keys=987,paid_price_encoded_plus_decoded=decoded['encoded_plus_arrow'],
               process=os.getpid(),native_exit=0,source_read_roles=dict(cats)))
        print(json.dumps(dict(stage='A65_EXPECTED_FROZEN',pid=os.getpid(),keys=987,
                         rss=rss(),elapsed_s=time.monotonic()-start)),flush=True)
    except BaseException:
        save(HERE/'expected_failure.json',dict(stage=stage,pid=os.getpid(),source_opens=reader.ledger,
             source_bytes=dict(cats),candidate_opens=0,raw_bucket_opens=0,peak_rss_bytes=rss()))
        raise


def build_expected(obs,declared,schedules,contracts,calendar,dates,ar,oracles,start):
    by_scope=defaultdict(list)
    for source,pid,period,_ in sorted(declared):
        by_scope[period,pid].append(source)
    summary=defaultdict(Counter)
    all_keys=set()
    out=HERE/'expected_rows.jsonl.gz'
    with out.open('xb') as f, gzip.GzipFile(fileobj=f,filename='',mtime=0,compresslevel=5) as z:
        for (period,pid),sources in sorted(by_scope.items()):
            view=Scope(pid,calendar,dates,obs[pid],ar,schedules[period],oracles,contracts)
            for source in sources:
                answer=view.calculate(source)
                z.write(canonical(answer)+b'\n')
                k=(answer['source_id'],answer['native_security_id'],answer['period_id'],answer['component_id'])
                assert k in declared and k not in all_keys
                all_keys.add(k)
                summary[period][answer['state']]+=1
            print(json.dumps(dict(stage='A65_EXPECTED_SCOPE',period=period,native=pid,keys=len(sources),total=len(all_keys),
                                  elapsed_s=round(time.monotonic()-start,3))),flush=True)
    assert all_keys==declared
    save(HERE/'expected_summary.json',dict(key_count=len(all_keys),states_by_period=summary,
        source_count=len(contracts),tolerances={'absolute':1e-12,'relative':1e-10},
        oracle='accepted independent Fraction monthly/H-L plus separate independent nominal/volume/moments/FF3/RF controls',
        proof='set digest covers each direct locator, each derived-return physical group, and all flattened leaves',
        manifest_member_paths_are_local_only=True,calculated_effects=False))


if __name__=='__main__':
    main()
