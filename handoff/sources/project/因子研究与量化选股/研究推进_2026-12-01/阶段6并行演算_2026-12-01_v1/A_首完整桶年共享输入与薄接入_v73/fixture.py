"""A73 native-local ARTIFICIAL packet and 12-month calendar for restart testing."""
from calendar import monthrange
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from prepare_bucket import canonical, pin, save, sha, persist, need

NATIVES=(800008,800072)


def at(d):
    return datetime.combine(d,time(21,tzinfo=timezone.utc))


def setup(folder,p,engine,schema):
    start=date(1997,12,31)
    days=set()
    for y in range(1997,2012):
        for m in range(1,13):
            d=date(y,m,monthrange(y,m)[1])
            if d<start or d>date(2010,12,31):
                continue
            while d.weekday()>4:
                d-=timedelta(days=1)
            days.add(d)
    d=date(2009,1,1)
    while d<=date(2011,1,5):
        if d.weekday()<5:
            days.add(d)
        d+=timedelta(days=1)
    days=sorted(days)
    session=[dict(date=a.isoformat(),close_at=at(a).isoformat(),input_ready_at=at(b).isoformat())
             for a,b in zip(days,days[1:])]
    ends={a.strftime('%Y%m'):(a,at(b)) for a,b in zip(days,days[1:]) if a.month!=b.month}
    ff=[dict(date=s['date'],state='KNOWN',market_nonmissing=True,
             assumed_available_at=ends[s['date'][:7].replace('-','')][1].isoformat(),
             locator=f'{engine.prefix}FF3:ARTIFICIAL_A73:{i}') for i,s in enumerate(session)
        if s['date'][:7].replace('-','') in ends]
    rf=[dict(month=m,state='VALID',value='0.0625' if i%2 else '0.125',
             assumed_available_at=t.isoformat(),locator=f'{engine.prefix}RF:ARTIFICIAL_A73:{i}')
        for i,(m,(d,t)) in enumerate(ends.items())]
    months=[f'2010{i:02}' for i in range(1,13)]
    membership={m:list(NATIVES if i>=4 else NATIVES[:1]) for i,m in enumerate(months)}
    clocks={m:dict(observation_endpoint=ends[m][0].isoformat(),
                   signal_available_at=(ends[m][1]+timedelta(seconds=1)).isoformat(),
                   qualification_model_clock=(ends[m][1]+timedelta(seconds=1)).isoformat())
                    for m in months}
    sources=sorted(engine.catalog)
    def keys(axis,ids):
        return sorted((m,n,s,'raw') for m in axis for n in ids if n in membership[m] for s in sources)
    allkeys=keys(months,NATIVES)
    plan=dict(exact_scope=dict(source_ids=sources,membership=membership,scheduled_clocks=clocks,native_ids=list(NATIVES),
                              keys=len(allkeys),canonical_keys_sha256=sha(canonical(allkeys))),phase_keys={})
    for label,axis in [('H1',months[:6]),('H2',months[6:])]:
        expect=keys(axis,NATIVES)
        groups=[]
        for local_ids in ([n] for n in NATIVES) if label=='H1' else (list(NATIVES),):
            sub=keys(axis,local_ids)
            if sub:
                groups.append(dict(sequence=len(groups)+1,native_ids=local_ids,keys=len(sub),
                                   expected_canonical_key_sha256=sha(canonical(sub))))
        plan['phase_keys'][label]=dict(periods=axis,keys=len(expect),key_sha256=sha(canonical(expect)),microbatches=groups)
    mats={}
    index={}
    car={};gid=0
    for j,n in enumerate(NATIVES):
        table=[]
        start_i=gid
        for i,s in enumerate(session):
            d=date.fromisoformat(s['date'])
            if j and d<date(2009,1,1):
                continue
            x=77.+i/8.+(i%11)/32.+j
            if d.year>2010:
                # Deliberate out-of-year shock. read_native cannot pass it to the engine.
                x=4000000.+j
            price=dict(high=x+1.25,low=x-.75,close=x,closeadj=x*1.125,closeunadj=x*2,
                       volume=-0.0 if i%53==0 else float(1200+i))
            at_=datetime.fromisoformat(s['input_ready_at'])
            if j and d==ends['201007'][0]:
                at_+=timedelta(seconds=5)
            if j and d==ends['201009'][0]:
                price['close']=None
            mask=8 if price['close'] is None else 0
            k=gid-start_i
            table.append(dict(native_security_id=n,ticker=f'ART{j}',date=d,source_row_id=gid,
                original_row_group=j,original_row_offset=k,source_namespace_id=1,carrier_row_group=j,
                carrier_row_offset=k,carrier_physical_ordinal=gid,
                field_issue_mask=mask,source_lastupdated_date=d,assumed_available_at=at_,published_at=None,available_at=None,
                ordinary_observation_ready=None,open=x,open_purpose_quality_ready=True,open_domain_ready=True,**price,
                **{f+'_purpose_quality_ready':not bool(mask&engine.api.code.month_plan['masks'][f]) for f in p.PRICES},
                **{f+'_domain_ready':None if price[f] is None else (price[f]>=0 if f=='volume' else price[f]>0) for f in p.PRICES}))
            gid+=1
        car[f'1:{j}']=dict(start=start_i,rows=len(table))
        arrow=pa.Table.from_pylist(table,schema=schema)
        sink=pa.BufferOutputStream();pq.write_table(arrow,sink,compression='zstd')
        path=folder/f'{n}.parquet';b=sink.getvalue().to_pybytes()
        persist(path,b)
        mats[str(n)]=pin(path,b)
        index[str(n)]=dict(windows=[dict(path=str(path),cache_row_group=0,rows=len(arrow),
            day_start=table[0]['date'].isoformat(),day_end=table[-1]['date'].isoformat(),
            part_sha256=sha(b),hash=p.exact_hash(arrow))])
    native_spec=dict(carriers=car,overlay_ids=[],original_prefix=[0,car['1:1']['start']],original_rows=gid,
                     overlay_tickers={},separation={})
    geo=dict(original_prefix=native_spec['original_prefix'],original_limit=gid,
             carrier_ranges={'1':[[g['start'],g['rows']] for g in car.values()],'2':[[0,1]]})
    saving=dict(sessions=session,ff3=ff,rf=rf,plan=plan,files=mats,input_index=index,native_spec=native_spec,geometry=geo,
                annotation='ARTIFICIAL_SYNTHETIC_ROWS_ONLY_NO_ACTUAL_QUOTE_SOURCES')
    save(folder/'input.json',saving)
    return saving


def packet(root,rx,c,p,schema,engine,cache_type):
    folder=root/'synthetic_input'
    if not folder.exists():
        folder.mkdir()
        setup(folder,p,engine,schema)
    b=(folder/'input.json').read_bytes()
    d=json.loads(b)
    proto=object.__new__(engine.b52.Pilot)
    proto.engine,proto.mod,proto.provenance=engine.api,engine.mod,engine.provenance
    rf=[dict(x,value=Decimal(x['value'])) for x in d['rf']]
    refs=proto.reference_dto(d['ff3'],rf)
    cache=cache_type(rx,c,p,schema,dict(source_groups=[dict(facts=v) for v in d['files'].values()]),
                     dict(observations=d['input_index']),owned_root=folder)
    return d['plan'],cache,d['sessions'],refs,d['geometry'],d['native_spec'],dict(public_fixture=sha(b))
