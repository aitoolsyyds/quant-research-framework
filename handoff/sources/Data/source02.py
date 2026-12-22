"""Development snapshots only. Pin archives as opaque bytes. Query allowlisted pre-2021 columns and partitions."""
from prepare import *
from collections import defaultdict
from pathlib import Path
from verify_01 import EXPECTED
from refresh02 import compare, check_business

MARKET=CENTRE/'02_标准化数据'
RAW=CENTRE/'01_原始数据源/Sharadar'
MASTER=ADM/'quality-v2.1-r1/证券历史区间/537f8545a4e9713d/候选'
DEFS=ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/field_dictionary.csv'
ARCHIVES={
'stocks':('02_股票行情','29c4220fef1d408a6d1fc87a628d4ba10be3f9c22bc310dcc68d6c48e848953c'),
'actions':('06_公司行动','b6b9d424ccd49f0cc5ec9f38115be167eca83dfc36b3cfbf01a4416640e604a2'),
'tickers':('01_证券基础信息','474eba0b217b03c203e28b0b922e7485b131f91aedcc9b4740b311bfb76b7919'),
'fundamentals':('04_财务报表','0bc5f03ad3afdd7974c75fb05d648de4a3b06ad8e2839000ba301f139ec2e9fe')}
SNAP='20261213-r1'
def key(src,record,part,end=''):
    path,h=one((k,v) for k,v in record['pins'].items() if part in k and k.endswith(end))
    return src.pin(disk(path),h)
def pin_file(src,p):
    return src.pin(p,src.pins['results/'+str(p.relative_to(ROOT))])
def approved_inputs(src,y,v):
    tables={}
    for name,(sub,h) in ARCHIVES.items():
        d=RAW/sub/name/SNAP
        receipted=src.read(d/(name+'.json'),h)
        meta=json.loads(pin_file(src,MARKET/name/SNAP/'manifest.json').read_bytes())
        require(all(meta.get(k)==value for k,value in receipted.items()),'raw-to-normal metadata '+name)
        # No archive extraction, no post-2020 field read.
        archive=src.pin(d/(name+'.zip'),meta['sha256'])
        require(archive.stat().st_size==meta['bytes'],'source length')
        tables[name]=meta
    src.pin(DEFS,'05ddc5b62e249f3057e3d534c1bb095f038ba8e48b691b30835df6482abeeedf')
    units={(r['table'],r['indicator']):(r['title'],r['unittype']) for r in readcsv(DEFS)}
    for col in ['open','high','low','close','volume']:
        title,unit=units['stocks',col]
        require('Split Adjusted' in title and unit==('numeric' if col=='volume' else 'USD/share'),'price basis')
    require('Dividends and Spinoffs' in units['stocks','closeadj'][0],'long basis')
    src.pin(PROJECT/'tools/金融数据中心/security_timeline.py','537f8545a4e9713d3fde591bcd632cd8ea68ac48c00aa482b2cbc9d613b28a6a')
    control=src.read(MASTER/'区间.json','7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde')
    for n in ('master.parquet','periods.parquet'): src.pin(MASTER/n,control['files'][n])
    key(src,y,'/候选/master.parquet')
    src.pin(DATA/'entitlement-evidence.json','300da5c57f1d6fea79ad39a6a47e2426cc9f987f4e1176da54db26276d3353b8')
    block=ROOT/'Windows-BusinessQuant/BQ-02/20261219.1第三轮阻塞审计及独立待恢复交接记录.json'
    src.pin(block,'5569a73ec5c63803f58205ca4403e8da5181cba747f8cc409a16d5fed0fe12af')
    return tables

def getfile(src,tables,name,year=None,v=None):
    suffix='/data.parquet' if name=='tickers' else '/year='+str(year)+'/data_0.parquet'
    require((name=='tickers' and year is None) or (name in ['stocks','actions','fundamentals'] and 2015<=year<=2020),'partition out of scope')
    k,h=one((k,h) for k,h in tables[name]['files'].items() if k.endswith(suffix))
    if v is not None:require(v['pins'][k]==h,'archive pointer conflict')
    p=disk(k)
    require(p.is_relative_to(MARKET/name/SNAP),'partition scope')
    return str(src.pin(p,h))

def table(db,table,p,columns='*',constraints='',args=None):
    db.execute(f'create or replace temp table {table} as select {columns} from read_parquet(?) {constraints}',[str(p) if type(p)!=list else p]+(args or []))
def strict(rows,expected):
    require(len(rows)==len(expected) and {r[0] for r in rows}==set(expected),'missing or duplicated attribution')
    return {r[0]:r[1:] for r in rows}
def ident(db,src,tables,v,times,records):
    obs=times['observation']
    lock=times['cutoff'][:10]
    start=times['input_sessions'][0]
    valid=set(r[0] for r in db.execute('select sid from required').fetchall())
    require({sha(x.encode()) for x in valid}==set(records),'stable key digest')
    table(db,'master',MASTER/'master.parquet','security_id sid,ticker,permaticker,cik,issuers,classes,price_role,cik_size',
          'where security_id in (select sid from required)')
    table(db,'ticker',getfile(src,tables,'tickers',v=v),'permaticker,ticker,currency',
        'where "table"=\'stocks\' and permaticker in (select permaticker from master)')
    checked=strict(db.execute('''select r.sid,m.ticker,r.ticker,m.permaticker,t.currency,m.issuers,m.classes,m.cik_size,m.price_role,
           t.ticker,m.cik is not null and m.cik<>'' from required r left join master m using(sid) left join ticker t using(permaticker)''').fetchall(),valid)
    require(len({r[0] for r in checked.values()})==len(valid)==len({r[2] for r in checked.values()}),'master collision')
    table(db,'periods',MASTER/'periods.parquet',
          'security_id sid,ticker,symbol_hint,exchange_hint,venue_evidence,known_from,known_to,segment,issue,transition,symbol_gap,market_gap,valid_from,valid_to,eligible,source_version',
          'where security_id in (select sid from required) and valid_from<=? and valid_to>?',[lock,start])
    def at(day):
        return strict(db.execute("""select sid,ticker,symbol_hint,exchange_hint,venue_evidence,known_from,known_to,segment,issue,
                 transition,symbol_gap,market_gap,eligible,source_version from periods where valid_from<=? and valid_to>?""",[day,day]).fetchall(),valid)
    seen=at(obs)
    locked_ids=at(lock)
    spans=strict(db.execute('select sid,count(*),min(valid_from),max(valid_to),countif(valid_from>? and valid_from<=?) from periods group by sid',[start,lock]).fetchall(),valid)
    for sid,(ticker,hint,perma,curr,issuers,classes,size,role,cross,has_cik) in checked.items():
        require((hint is None if records[sha(sid.encode())]['scope']=='outside' else ticker==hint) and ticker==cross and perma and curr=='USD' and role=='stocks','master, currency or role')
        a=seen[sid]
        b=locked_ids[sid]
        require(a[0]==ticker==b[0] and a[11]==b[11]=='NO' and a[12]==b[12]==SNAP,'period validation changed')
        count,earliest,last,edges=spans[sid]
        row=records[sha(sid.encode())]
        row['identity']=dict(stable_id_crosscheck=True,known_time=bool(a[4] or a[5] or b[4] or b[5]),
             mapped_issuer=bool(has_cik and issuers==1),class_unique_in_snapshot=classes==1,
             issuer_key_collision_risk=bool(not has_cik or size!=1),symbol_hint_differs=a[1]!=ticker,exchange_evidence=a[3],
             venue_hint='XNAS' if a[2]=='NASDAQ' else 'unknown' if not a[2] else 'outside',
             initial_start_after_window=earliest>start,segments=count,change_boundaries=edges,lock_segment_changed=a[6]!=b[6],
             source_issue=bool(a[7] or b[7]),symbol_gap=bool(int(a[9]) or int(b[9])),venue_gap=bool(int(a[10]) or int(b[10])),
             verified_for_ranking=False)
    return valid
def exclusions(db,src,day,records):
    z=json.loads(pin_file(src,Z/'开封前核对.json').read_bytes())
    path=key(src,z,'资格合并重排-','/2020每日.parquet')
    table(db,'amended',path,'sid,reason,up_rank is not null included','where d=?',[day])
    rows=db.execute("""select r.sid,d.pos is not null,r.scored,a.included,a.reason
            from required r join details d using(sid) left join amended a using(sid)""").fetchall()
    require(len(rows)==len(records)-1,'reason denominator')
    changed=Counter()
    for sid,original,final,included,why in rows:
        require(final==bool(included),'frozen versus merged')
        if original and not final:
            require(why and why!='','exclusion reason')
            records[sha(sid.encode())]['additional_exclusion']=why
            changed[why]+=1
    return dict(changed)
def rawpanel(db,src,y,lane,times,inside,records):
    day=times['observation']
    monthly=lane=='long'
    anchor=key(src,y,'/JKP153%3Aret_12_1/' if monthly else '/TALIB%3A%3AROC/',day[:7]+'.parquet')
    if monthly:
        fields='closeadj[1],closeadj[12],modeled_return,closeadj,source_row_ids,null,null'
    else:
        fields='lag_close,current_close,modeled_roc_pct,[lag_close,current_close],[lag_source_row_id,current_source_row_id],strict_known_at_proven,lag_day'
    rows=strict(db.execute('select security_id,cutoff_utc,formula_version,numerical_status,'+fields+' from read_parquet(?) where observation_date=?',[str(anchor),day]).fetchall(),inside)
    compare_at=strict(db.execute('select sid,x,y,raw,version from details').fetchall(),inside)
    byid={}
    for sid,(cut,formula,status,x,z,raw,series,refids,strictknown,lag) in rows.items():
        require((x,z,raw,formula)==compare_at[sid] and et(cut)==et(times['cutoff']),'changed numerical input')
        require((status=='VALID')==(raw is not None) and not strictknown,'status')
        require(len(refids)==len(series)==(12 if monthly else 2) and (monthly or lag==times['input_sessions'][0]),'series length')
        keyhash=sha(sid.encode())
        records[keyhash]['frozen_input']=dict(numerical=status,source_rows=sum(x is not None for x in refids),
             strict_time_proven=False,ordinal_digest=sha(encode(refids)))
        byid[sid]=dict(zip(times['input_sessions'] if monthly else [lag,day],series))
    return byid
def risk(db,src,y,lane,times,inside,records):
    day=times['observation']
    anchor=key(src,y,'/TALIB%3A%3ANATR/',day[:7]+'.parquet')
    rows=db.execute('''select security_id,formula_version,numerical_status,seed_date,strict_known_at_proven,cutoff_utc,
        modeled_natr_pct is not null,modeled_natr_pct,atr,close from read_parquet(?) where observation_date=?
        and security_id in (select sid from details)''',[str(anchor),day]).fetchall()
    require(len(rows)==len({r[0] for r in rows}),'risk key collision')
    byid={row[0]:row[1:] for row in rows}
    if lane=='short':
        original=strict(db.execute("select sid,held_natr,risk_version,seed_date from read_parquet(?) where d=? and freq=?",[str(Y/'每日诊断.parquet'),day,lane]).fetchall(),inside)
    for sid in inside:
        record=records[sha(sid.encode())]
        if sid not in byid:
            require(lane=='long','short risk missing')
            record['risk']=dict(present=False,numeric=False,available=False,reason='missing_key')
            continue
        formula,state,seed,proven,cut,numeric,val,atr,close=byid[sid]
        require(not proven and seed=='2018-01-02','risk scope')
        if numeric:require(close>0 and atr>=0 and math.isclose(val,100*atr/close,rel_tol=1e-10,abs_tol=1e-11),'risk unit')
        if lane=='short':require(original[sid]==(val,formula,seed),'risk attribution')
        record['risk']=dict(present=True,numeric=numeric,available=False,source_state=state,
                version=formula,seed=seed,source_cutoff=et(cut).isoformat(),cutoff_after_lock=et(cut)>et(times['cutoff']),reason='after_lock_and_no_strict_clock' if et(cut)>et(times['cutoff']) else 'no_strict_clock')
