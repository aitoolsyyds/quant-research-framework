"""Independent field/clock/locator contracts and selected math, before B57 outputs."""
import ast
from bisect import bisect_right
from collections import Counter
from contextlib import contextmanager
import csv
from datetime import date, datetime,timezone
from decimal import Decimal,localcontext
from fractions import Fraction as F
import gzip
from hashlib import sha256
from io import BytesIO,TextIOWrapper
import json
import math
import os
from pathlib import Path
import resource
import struct
import sys
import time
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
P=N.parents[1]
CTL=P/'中控/新中控接手_2026-12-01'
B51=N/'B_首批61真实行情输入物化_v51'
B52=N/'B_正式供给采用与参考准备_v52'
OPEN=N/'B_PRICE265_open窄表正式恢复_v55_2'
B54=N/'B_PRICE265原生供给与open读集_v54'
C44=N/'C_REAL价格265共享接入_v44'
C39=N/'C_有限窗口135共享上下文_v39'
C41=N/'C_蜡烛61共享上下文_v41'
B28=N/'B_递归77共享上下文_v28'
D46=N/'D_REAL统一计算入口_v46'
PINS={B51:'4bbad48be93231a5b6973776e14e5cf3711c97b98504524552a3eb942fc8148b',
      B52:'ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc',
      OPEN:'122d7df8c71dc001796f1e489f814474cf22594ea6c18b42ee2e6c59aceb51fb',
      B54:'a161bc3c54270aeab1007123e9e8725591d4d61262c038567d4a6b44b563bddb',
      C44:'43970e7d71ff19d78fca07e35c2389d339c10585ed64c3021361bb8350de1589',
      C39:'f0689ccdc1058477a5a3ccce43d2553e1768c2e86834a121ec85517e31418268',
      C41:'c924216b18d84f3384ae9572872cb253d5c67da54bc3000c02c136b5697cbbb6',
      B28:'03badf9d08e4b9e4f657989000bfdc8b88435dbce6996e00fcbec8d80cc57557',
      D46:'aa885e2df4cec897113bc3643e7ccf1a4e99088c1394c7434f98b5ffcf59f818'}
FIELDS=['open','high','low','close','closeadj','closeunadj','volume']
MASKS=dict(zip(FIELDS,(897,898,900,776,800,832,784)))
UNITS=dict.fromkeys(FIELDS[:4],'USD_PER_SNAPSHOT_SPLIT_SHARE')
UNITS.update(closeadj='VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX',closeunadj='USD_PER_EVENT_DATE_SHARE',volume='SNAPSHOT_SPLIT_SHARES')
MODEL='legacy-first-strictly-next-XNAS-session-close-v1-assumption'
CAP={'control':64*2**20,'observed':32*2**20,'open':8*2**20,'reference':8*2**20}
READS=[]
TOTAL=Counter(reference=110144)  # conservative charge for earlier public header preview
DECODED={}
PINS_USED={}
ATTEMPT=os.getenv('C74_ATTEMPT','')
OLD_BASE='6b9fcf3a7a1c49dd83be12172ccff099'
STATUS={}
COUNTS=Counter()


def digest(b):return sha256(b).hexdigest()
def wire(o):return json.dumps(o,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def lookup(m):return {r.get('relative_path') or r['path']:r for r in m['files']}
def at(s):return datetime.fromisoformat(s).astimezone(timezone.utc) if isinstance(s,str) else s.astimezone(timezone.utc)
def compacttime(s):return at(s).isoformat() if s is not None else None
def bits(x):return struct.pack('>d',x).hex() if x is not None else None


def read(p,pin,lane='control'):
    p=Path(p).resolve()
    assert p.is_relative_to(P) and p not in PINS_USED
    assert 'B_首批价格' not in str(p) and 'dependency_windows' not in p.name
    n=p.stat()
    sha=pin if isinstance(pin,str) else pin['sha256']
    size=n.st_size if isinstance(pin,str) else pin['bytes']
    assert n.st_size==size and TOTAL[lane]+size<=CAP[lane],p
    raw=p.read_bytes()
    n2=p.stat()
    assert (n.st_size,n.st_ino,n.st_mtime_ns)==(n2.st_size,n2.st_ino,n2.st_mtime_ns),p
    PINS_USED[p]=sha
    TOTAL[lane]+=len(raw)
    READS.append(dict(path=str(p),role=lane,bytes=len(raw),sha256_actual=digest(raw)))
    assert len(raw)==size and READS[-1]['sha256_actual']==sha,p
    return raw


def table(p,pin,lane):
    b=read(p,pin,lane)
    meta=pq.ParquetFile(pa.BufferReader(b)).metadata
    # Footer preflight charges all Arrow fields below. Existing B51 independent
    # acceptance provides deterministic exact decoded bound for this same file.
    if lane=='observed':assert meta.num_rows==46114 and len(b)+18684938<=CAP[lane]
    if lane=='open':assert meta.num_rows==35128 and len(b)+meta.num_rows*32<=CAP[lane]
    t=pq.read_table(pa.BufferReader(b),use_threads=False)
    DECODED[lane]=t.nbytes
    assert len(b)+t.nbytes<=CAP[lane]
    return t


def control():
    m={folder:lookup(json.loads(read(folder/'delivery_manifest.json',pin))) for folder,pin in PINS.items()}
    def source(folder,name):
        p=folder/name
        binding=m[folder][name] if name in m[folder] else m[folder][str(p)]
        return json.loads(read(p,binding))
    b51=source(B51,'prepared_input_v1/input_manifest.json')
    b52=source(B52,'prepared_binding.json')
    schema=source(B52,'bindings.json')
    open_control=source(OPEN,'prepared_open_v1/completion.json')
    plan=source(B54,'open_projection_plan.json')
    price=source(C44,'plan.json')
    assert open_control['open_plan_sha256']==PINS_USED[B54/'open_projection_plan.json']
    assert b51['run_id']==open_control['b51_projection_run_id']==OLD_BASE
    assert open_control['state']=='EXHAUSTED_SUCCESS' and open_control['projection_rows']==35128
    assert b52['manifest']['typed_projection_sha256']==b51['canonical_arrow_sha256'] and b52['manifest']['origin']=='REAL'
    fixed=source(D46,'catalog.json')['records']
    finite=source(C39,'routes135.json')
    candle=source(C41,'routes61.json')
    actual=source(C41,'actual_OHLC_dependencies.json')
    recursive=source(B28,'bindings.json')['records']
    native_plan=schema['a60_first61_exact_price_readset.json']
    readset=json.loads(read(native_plan['path'],native_plan))
    desc=json.loads(read(schema['descriptor']['path'],schema['descriptor']))
    cal_name='public_reference_buffers/XNAS_alias_schedule_1971_2026.csv.gz'
    ctl=dict(m=m,forensic_shapes=b52['physical_shape'],open_control=open_control,plan=plan,price=price,fixed=fixed,
         finite=finite,candle=candle,actual=actual,recursive=recursive,readset=readset,descriptor=desc,cal_name=cal_name)
    assert set(price['source_ids'])==set(price['records']) and len(price['source_ids'])==265
    assert sum(len(fixed[s]['components']) for s in price['source_ids'])==316
    expected=source_rules(ctl)
    assert set(expected)==set(price['source_ids'])
    ctl['routes']=expected
    return ctl


def timeline(c):
    name=c['cal_name']
    raw=read(B52/name,c['m'][B52][name],'reference')
    with gzip.GzipFile(fileobj=BytesIO(raw),mode='rb') as gz:
        full=[(r['session_date'],compacttime(r['close'])) for r in csv.DictReader(TextIOWrapper(gz,encoding='utf-8'))]
    earlier,later=c['readset']['input_range']
    selected=[(d,t) for d,t in full if d>=earlier]
    stop=next(i for i,(d,t) in enumerate(selected) if d>later)
    cal=[dict(date=d,close_at=t,ready_at=n[1]) for (d,t),n in zip(selected[:stop+1],selected[1:stop+2])]
    assert len(cal)==c['forensic_shapes']['calendar_sessions']==7045 and [r['date'] for r in cal]==sorted({r['date'] for r in cal})
    c['calendar']=cal
    c['index']={r['date']:i for i,r in enumerate(cal)}
    return cal


def observations(c):
    rawpath=B51/'prepared_input_v1/observed_prices.parquet'
    oppath=OPEN/'prepared_open_v1/open_observed.parquet'
    open_t=table(oppath,c['m'][OPEN]['prepared_open_v1/open_observed.parquet'],'open')
    raw_t=table(rawpath,c['m'][B51]['prepared_input_v1/observed_prices.parquet'],'observed')
    assert open_t.schema.names==['permaticker','date','source_row_id','open']
    assert open_t['open'].type==pa.float64()
    sink=pa.BufferOutputStream()
    with pa.ipc.new_stream(sink,open_t.schema.remove_metadata()) as writer:
        writer.write_table(open_t.combine_chunks().replace_schema_metadata(None))
    assert digest(memoryview(sink.getvalue()))==c['open_control']['open_content_sha256']
    opened={}
    for b in open_t.to_batches(max_chunksize=4096):
        for r in b.to_pylist():
            k=(r['permaticker'],r['date'].isoformat(),r['source_row_id'])
            assert k not in opened
            opened[k]=r['open']
    bounds={int(i):tuple(ab) for i,ab in c['plan']['source_input_ranges'].items()}
    cal=c['calendar']
    index=c['index']
    desc=c['descriptor']
    pref=desc['source_row_group_prefix']
    limit=desc['source']['source_rows']
    if pref[-1]==limit:pref=pref[:-1]
    found=set()
    order=set()
    raw_seen=set()
    out={}
    pilot_origin=Counter()
    for b in raw_t.to_batches(max_chunksize=4096):
        for r in b.to_pylist():
            pid=r['native_security_id']
            d=r['date'].isoformat()
            assert r['security_id']==f'SHARADAR:{pid}' and r['native_key_state']=='EXACT_SNAPSHOT_JOIN'
            assert r['available_at'] is r['published_at'] is None and r['availability_model_id']==MODEL
            oid=r['parquet_physical_ordinal']
            rg=r['source_row_group']
            offset=r['source_row_offset']
            assert oid==r['source_row_id'] and oid not in order and (pid,d) not in raw_seen
            assert 0<=oid<limit and bisect_right(pref,oid)-1==rg and oid-pref[rg]==offset and d in index
            assert r['source_snapshot_id']==desc['source']['source_snapshot_id'] and r['source_file_id']==desc['source']['source_file_id']
            assert r['unit_version']==desc['unit_version']
            raw_seen.add((pid,d));order.add(oid)
            stamp=compacttime(r['assumed_available_at'])
            assert stamp is None or stamp>=cal[index[d]]['ready_at']
            for f in FIELDS[1:]:
                v=r[f];domain=None if v is None else math.isfinite(v) and (v>=0 if f=='volume' else v>0)
                assert r[f+'_purpose_quality_ready'] is (not bool(r['field_issue_mask']&MASKS[f]))
                assert r[f+'_domain_ready'] is domain
            if pid not in bounds or not bounds[pid][0]<=d<=bounds[pid][1]:
                pilot_origin['not_used_post_cut_or_other_native']+=1
                continue
            k=pid,d,oid
            assert k in opened
            found.add(k)
            values={}
            for f in FIELDS:
                v=opened[k] if f=='open' else r[f]
                invalid=r['field_issue_mask']&MASKS[f] or v is not None and (not math.isfinite(v) or (v<0 if f=='volume' else v<=0))
                st='SOURCE_NULL' if v is None else 'KNOWN_INVALID' if invalid else 'VALID'
                values[f]=[st,v if st=='VALID' else None]
            out[pid,index[d]]=dict(clock=stamp,locator=f'B54_REAL:P:{rg}:{offset}:{oid}',leaf=values)
            pilot_origin['within_per_native_prefix']+=1
    assert len(set(opened))==len(found)==len(out)==35128 and set(opened)==found and len(raw_seen)==46114
    c['observations']=out
    c['bounds']=bounds
    c['namespace']={k:desc['source'][k] for k in ('source_snapshot_id','source_file_id')}
    STATUS['observations']=dict(counts=dict(pilot_origin),roles=FIELDS,mask=MASKS)


def source_rules(c):
    rules={}
    f={r['_sid']:r for r in c['finite']['routes']}
    w={r['_sid']:r for r in c['candle']['routes']}
    for sid,plan in c['price']['records'].items():
        group=plan['group']
        fixed=c['fixed'][sid]
        recursive=c['recursive'].get(sid) if group=='S03' else None
        route=recursive['accepted_route'] if recursive else (f if group=='S01' else w)[sid]
        version=recursive['source_fixed_project_reference'] if recursive else route['project_version']
        assert route['route_id']==plan['selected_route_id'] and route['parameters']==fixed['parameters']
        assert version==fixed['effective_project_version']
        outputs=recursive['outputs'] if recursive else route.get('outputs') or [sid]
        assert outputs==fixed['components']
        kinds=fixed['raw_kind_contract']
        kinds={k:kinds[k] if isinstance(kinds,dict) else kinds for k in outputs}
        kinds={k:('float64' if v=='float' else v) for k,v in kinds.items()}
        assert set(kinds.values())<={'float64','integer'}
        rule=dict(group=group,component_kinds=kinds,parameters=fixed['parameters'],route_id=route['route_id'],
                  project_version=version,source_version=fixed['source_version'],kind=route['kind'])
        if recursive:
            seed={'TALIB::RSI':'2018-01-02','TALIB::STC':'1997-12-31'}.get(sid,route.get('registered_seed_start'))
            assert seed
            rule.update(kind=recursive['kind'],seed=seed,seed_policy=recursive['seed_policy'],
                        min_prefix=recursive['minimum_prefix_bars'],fields=recursive['fields'],
                        units=route.get('source_entry',{}).get('output_units',route.get('source_entry',{}).get('units')))
        elif route['kind'].startswith('technical'):
            d=route['source_entry']
            groups=(c['finite'] if group=='S01' else c['candle'])['groups']
            mode='ta17' if route['kind']=='technical17' else groups[route['group']]['technical_kind']
            fields=c['actual'][sid]['actual_fields'] if mode=='v4' else d.get('fields',['close'])
            rule.update(kind=mode,fields=fields,span=d.get('container_bars',d.get('window_container_bars')),
                        name=d.get('name',d.get('function','')).lower(),units=d.get('output_units',d.get('units')))
            assert type(rule['span']) is int and rule['span']>0
        elif route['group']=='momroc':
            assert sid in ('TALIB::MOM','TALIB::ROC')
            rule.update(kind='momroc')
        elif route['kind'] in ('close_series','qlib26','rsqr'):
            if sid.startswith('QLIB::'):
                rule.update(kind='qlib',formula=route['parameters']['formula'])
                qlib_dependencies(rule['formula'],206)
            else:
                rule.update(kind='formulaic_span',span={'009':6,'024':200,'046':21,'049':21,'051':21}[sid[-3:]])
        else:
            assert route['kind']=='quick3',sid
        rules[sid]=rule
    return rules


def qlib_dependencies(formula, endpoint):
    tree=ast.parse(formula.replace('$',''),mode='eval')
    roles={}
    rolling={'Mean','Std','Rank','Sum','Max','Min','Slope','Resi','Rsquare','Quantile','IdxMax','IdxMin','Corr'}
    def walk(node, slots):
        if isinstance(node,ast.Name):
            roles.setdefault(node.id,set()).update(slots)
        elif isinstance(node,ast.Call):
            name=node.func.id
            if name=='Ref':
                k=ast.literal_eval(node.args[1])
                walk(node.args[0],{i-k for i in slots} if k else {0})
                return
            operands=node.args
            if name in rolling:
                n=2 if name=='Corr' else 1
                width=ast.literal_eval(node.args[n]) or endpoint+1
                slots={i-j for i in slots for j in range(width)}
                operands=operands[:n]
            else:
                assert name in {'Greater','Less','Abs','Log'},name
            for a in operands:
                walk(a,slots)
        else:
            for child in ast.iter_child_nodes(node):
                walk(child,slots)
    walk(tree,{endpoint})
    assert roles.keys()<=set(FIELDS),roles.keys()
    return roles


def positions(sid,rule,t,index,date):
    kind=rule['kind']
    if 'seed' in rule:
        s=rule['seed']
        if date<s:return {},'BEFORE_REGISTERED_SEED'
        if s not in index:return {},'DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX'
        return {f:range(index[s],t+1) for f in rule['fields']},None
    if kind=='qlib':return qlib_dependencies(rule['formula'],t),None
    if kind=='momroc':return {'close':{t-10,t}},None
    if kind=='formulaic_span':return {'close':range(t-rule['span']+1,t+1)},None
    if kind=='quick3':
        return ({'close':{t-1,t},'volume':{t-1,t}} if sid=='FORMULAIC101:012'
                else {f:{t} for f in ('open','close') if sid=='QLIB::KMID'}
                if sid=='QLIB::KMID' else {f:{t} for f in ('open','high','low','close')}),None
    n=rule['span']
    start=t-n+1
    if start<0:return {},'INSUFFICIENT_MINIMUM_HISTORY'
    name=rule['name']
    dep={f:range(start,t+1) for f in rule['fields']}
    if kind=='ta17' and name in ('rocp','rocr','rocr100'):
        dep={'close':{start,t}}
    if kind=='v3':
        if name=='trange':dep={'high':{t},'low':{t},'close':{t-1}}
        if name in ('chop','choptr'):
            lookback=rule['parameters'].get('optInTimePeriod',n-1)
            dep={'high':range(t-lookback+1,t+1),'low':range(t-lookback+1,t+1),'close':range(t-lookback,t)}
        if name=='willr':dep['close']={t}
        if name=='cdlengulfing':dep={f:{t-1,t} for f in ('open','close')}
        if name=='cdldoji':
            dep={'open':{t},'close':{t},'high':range(start,t),'low':range(start,t)}
        if name in ('cdllongleggeddoji','cdldragonflydoji','cdlgravestonedoji'):
            dep['open']=dep['close']={t}
        if name in ('cdlspinningtop','cdlhighwave'):
            dep={'open':range(start,t+1),'close':range(start,t+1),'high':{t},'low':{t}}
    return dep,None


def span_codes(slots):
    runs=[]
    for i in sorted(set(slots)):
        if runs and i==runs[-1][1]+1:
            runs[-1][1]=i
        else:
            runs.append([i,i])
    return runs


def literal(sid, dep, values, t, params):
    close=values.get('close',{})
    F0=lambda x:F.from_float(x)
    if sid=='TALIB::SMA':
        return sum(map(F0,close.values()),F(0))/len(close)
    if sid in ('TALIB::MOM','TALIB::ROC','TALIB::ROCP','TALIB::ROCR','TALIB::ROCR100'):
        old,new=map(F0,(close[min(close)],close[t]))
        if sid=='TALIB::MOM':return new-old
        ratio=new/old
        return {'TALIB::ROC':100*(ratio-1),'TALIB::ROCP':ratio-1,'TALIB::ROCR':ratio,'TALIB::ROCR100':100*ratio}[sid]
    if sid in ('TALIB::EMA','TALIB::RSI'):
        vals=[Decimal.from_float(close[i]) for i in sorted(close)]
        n=params['optInTimePeriod'] if sid=='TALIB::EMA' else 14
        with localcontext() as ctx:
            ctx.prec=80
            if sid=='TALIB::EMA':
                e=sum(vals[:n])/n
                for v in vals[n:]:
                    e+=(v-e)*2/(n+1)
                return e
            changes=[b-a for a,b in zip(vals,vals[1:])]
            up=sum(max(0,v) for v in changes[:n])/Decimal(n)
            down=sum(max(0,-v) for v in changes[:n])/Decimal(n)
            for v in changes[n:]:
                up=(up*(n-1)+max(0,v))/n
                down=(down*(n-1)+max(0,-v))/n
            return 100*up/(up+down) if up+down else Decimal(50)
    if sid=='QLIB::MA':
        return sum(map(F0,close.values()),F(0))/len(close)/F0(close[t])
    if sid=='QLIB::RANK':
        less=sum(x<close[t] for x in close.values())
        equal=sum(x==close[t] for x in close.values())
        return F(2*less+equal+1,2*len(close))
    if sid in ('QLIB::KMID','FORMULAIC101:101'):
        o=F0(values['open'][t]);cl=F0(close[t])
        denom=o if sid=='QLIB::KMID' else F0(values['high'][t])-F0(values['low'][t])+F('0.001')
        return (cl-o)/denom if denom else None
    if sid=='FORMULAIC101:012':
        delta=values['volume'][t]-values['volume'][t-1]
        return (int(delta>0)-int(delta<0))*(F0(close[t-1])-F0(close[t]))
    if sid=='TALIB::CDLENGULFING':
        a,b=values['open'][t-1],close[t-1]
        o,c=values['open'][t],close[t]
        if c>=o and b<a and ((c>=a and o<b) or (c>a and o<=b)):flag=1
        elif c<o and b>=a and ((o>=b and c<a) or (o>b and c<=a)):flag=-1
        else:flag=0
        return flag*(100 if o!=b and c!=a else 80)
    if sid=='TALIB::CDLDOJI':
        ranges=[F0(values['high'][i])-F0(values['low'][i]) for i in sorted(values['high'])]
        return 100 if 10*abs(F0(close[t])-F0(values['open'][t]))<=sum(ranges[-10:]) else 0
    return None


def units_for(rule,component,state):
    default='declared integer candle event code' if rule['group']=='S02' else 'bound source units'
    answer={default}
    units=rule.get('units')
    if isinstance(units,str):
        answer.add(units)
    if isinstance(units,dict) and component in units:
        answer.add(units[component])
    if isinstance(units,list):
        answer.add(units[list(rule['component_kinds']).index(component)])
    if rule['group']=='S02':answer.add('integer candle event code')
    if rule['kind']=='RSI_C':answer.add('dimensionless RSI points; flat50, period14, fixed seed')
    if rule['kind']=='STC_CERTIFIED':answer.add('dimensionless STC rational-unity oscillator')
    if rule['kind'] in ('MAMA_CERTIFIED','HT_CERTIFIED','STATE_CERTIFIED','MAMA_HT_CERTIFIED','HT_FULL_STATE'):answer.update(('integer trend flag','bound full-state source units'))
    return sorted(answer)


def expectations(c):
    rules=c['routes'];index=c['index'];cal=c['calendar'];cells=c['observations']
    scope=c['plan']['scope']
    assert len(scope)==4 and sum(len(q['output_ids']) for q in scope)==16
    for q in scope:
        d=q['observation_endpoint'];t=index[d];score=compacttime(q['signal_at'])
        assert q['period_id']==d and score==cal[t]['ready_at']
        for symbol in q['output_ids']:
            pid=int(symbol.split(':')[1])
            assert d<=c['bounds'][pid][1]
            for sid,rule in rules.items():
                dep,early=positions(sid,rule,t,index,d)
                status=Counter()
                latest=None
                values={}
                for f,indices in dep.items():
                    vals=values[f]={}
                    for i in indices:
                        if i<0:
                            status['STRUCTURAL_PREHISTORY']+=1
                            continue
                        assert i<=t
                        row=cells.get((pid,i))
                        ready=cal[i]['ready_at']
                        clock=row['clock'] if row else ready
                        if clock is None or not ready<=clock<=score:
                            status['UNKNOWN_OR_OUTSIDE_CLOCK']+=1
                            continue
                        latest=max(latest,clock) if latest else clock
                        st,val=row['leaf'][f] if row else ('NO_OBSERVATION',None)
                        status[st]+=1
                        if st=='VALID':vals[i]=val
                missing=sum(v for k,v in status.items() if k!='VALID')
                state=['FINITE','SOURCE_NULL','HELD']
                if early:state=['HELD'] if early=='DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX' else ['SOURCE_NULL']
                elif status['UNKNOWN_OR_OUTSIDE_CLOCK']:state=['HELD']
                elif 'seed' in rule and (missing or len(next(iter(dep.values())))<rule['min_prefix']):state=['SOURCE_NULL']
                elif (rule['group']=='S02' or rule['kind'] in ('v3','v5','v6','v7')) and missing:state=['SOURCE_NULL']
                elif rule['kind'] in ('momroc','quick3','ta17','formulaic_span') and missing:state=['SOURCE_NULL']
                elif rule['kind'] in ('momroc','quick3','RSI_C','ta17','v3','v4','v5','v6','v7','TECHNICAL_PREFIX','formulaic_span','qlib'):state=['FINITE','SOURCE_NULL']
                ans=None
                if not early and missing==0 and (not 'seed' in rule or len(next(iter(dep.values())))>=rule['min_prefix']):
                    ans=literal(sid,dep,values,t,rule['parameters'])
                    if ans is not None:state=['FINITE']
                runs={f:span_codes(ix) for f,ix in dep.items()}
                for comp,kind in rule['component_kinds'].items():
                    COUNTS['keys']+=1
                    COUNTS['exact_state']+=len(state)==1
                    if ans is not None:COUNTS['finite_literal:'+sid]+=1
                    raw_expected=None if ans is None else dict(type=type(ans).__name__,exact=str(ans))
                    yield dict(key=[sid,d,symbol,comp],origin='REAL',native_security_id=pid,
                               observation_endpoint=d,actual_published_at=None,actual_available_at=None,
                               availability_model_id=MODEL,signal_available_at=score,latest_input_available_at=latest,
                               route_id=rule['route_id'],project_version=rule['project_version'],source_version=rule['source_version'],
                               parameters=rule['parameters'],scalar_kind=kind,units=units_for(rule,comp,state),
                               leaf_fields={f:'stocks.'+f for f in dep},leaf_units={f:UNITS[f] for f in dep},
                               leaves=runs,leaf_states=dict(status),allowed_states=state,early_reason=early,
                               seed_policy=rule.get('seed_policy'),seed=rule.get('seed'),raw_expected=raw_expected)


def new_gzip(p,records):
    with gzip.open(p,'xb',compresslevel=4) as stream:
        for row in records:stream.write(wire(row)+b'\n')
    return dict(path=str(p),bytes=p.stat().st_size,sha256=digest(p.read_bytes()))


def checkpoint(c,base):
    cal=c['calendar']
    p=new_gzip(base/'independent_inputs.jsonl.gz',
               ([pid,i,row] for (pid,i),row in sorted(c['observations'].items())))
    scope=base/'scope_and_rules.json'
    scope.write_bytes(wire(dict(calendar=cal,routes=c['routes'],scope=c['plan']['scope'],bounds=c['bounds'],
                                namespace=c['namespace'],units=UNITS,model=MODEL)))
    STATUS['input_checkpoint']=[p,dict(path=str(scope),bytes=scope.stat().st_size,sha256=digest(scope.read_bytes()))]


def main():
    assert ATTEMPT in ('public','actual_run1')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    base=H/ATTEMPT
    base.mkdir()
    started=time.monotonic()
    print(f'START {ATTEMPT} pid={os.getpid()}',flush=True)
    rc=1
    try:
        c=control()
        timeline(c)
        if ATTEMPT=='public':
            assert qlib_dependencies('Mean($close, 5)/Ref($close, 10)',15)=={'close':{5,11,12,13,14,15}}
            assert qlib_dependencies('Rank(Ref($close, 0), 5)',15)=={'close':{0}}
            assert span_codes({5,6,1,2,0,8})==[[0,2],[5,6],[8,8]]
            assert literal('TALIB::MOM',{}, {'close':{0:10.,10:12.}},10,{})==F(2)
            assert literal('QLIB::RANK',{}, {'close':{0:3.,1:3.,2:1.,3:3.}},3,{})==F(3,4)
            assert literal('FORMULAIC101:012',{}, {'close':{0:7.,1:8.},'volume':{0:0.,1:2.}},1,{})==-1
            STATUS['public_checks']=6
        else:
            # Persist exact file authorization before either paid-derived payload is opened.
            sources=[(str(B51/'prepared_input_v1/observed_prices.parquet'),c['m'][B51]['prepared_input_v1/observed_prices.parquet']),
                     (str(OPEN/'prepared_open_v1/open_observed.parquet'),c['m'][OPEN]['prepared_open_v1/open_observed.parquet'])]
            (base/'prebody.json').write_bytes(wire(dict(controls=READS,selected_inputs=sources,pid=os.getpid())))
            observations(c)
            checkpoint(c,base)
            print('INPUT_CHECKPOINT_FROZEN rows=35128',flush=True)
            STATUS['expected']=new_gzip(base/'expected_keys.jsonl.gz',expectations(c))
            assert COUNTS['keys']==5056
        rc=0
    except BaseException as err:
        STATUS['failure']=dict(type=type(err).__name__,message=str(err),traceback=traceback.format_exc())
        print(STATUS['failure']['traceback'],flush=True)
    finally:
        usage=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        (base/'receipt.json').write_bytes(wire(dict(exit_code=rc,pid=os.getpid(),seconds=time.monotonic()-started,
            rss_bytes=usage if sys.platform=='darwin' else usage*1024,threads=2,read_ledger=READS,charged=dict(TOTAL),
            arrow_bytes=DECODED,counts=dict(COUNTS),details=STATUS,producer_bodies=0,raw_source_bodies=0,
            public_calendar_header_prior_audit_charge=110144)))
        print(f'END {ATTEMPT} pid={os.getpid()} exit={rc} counts={dict(COUNTS)}',flush=True)
    return rc


if __name__=='__main__':
    sys.exit(main())
