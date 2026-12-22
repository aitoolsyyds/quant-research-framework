"""Frozen developer observations only. No live signals or prospective prices."""
from handoff import *
from zoneinfo import ZoneInfo
from datetime import timedelta
from collections import Counter
import gzip, io, math, duckdb
CENTRE=ROOT/'金融数据中心'
ADM=CENTRE/'00_执行管理'
Z=ADM/'V3.2独立收益标签/ed33ce4d8ab6fc5f/开发段名单冻结-fc839e58b27e'
V=ADM/'V4.0五榜收益/4e52778143f50212'
Y=ROOT/'因子历史库/研究与榜单/V3.2历史诊断/51c484295f7d9f7b/2020'
CALENDAR=ROOT/'05_数据与运行支撑/项目地图/V1.2并行分派/monthly/wave9/month61.29.2018/run_002/bucket_29/verified_input_v1/XNAS_alias_schedule_1971_2026.csv.gz'
W=ROOT/'Windows-Framework'
NY=ZoneInfo('America/New_York')
DATES={'long':'2020-10-30','short':'2020-11-25'}
def et(v):
    dt=datetime.fromisoformat(v)
    require(dt.utcoffset() is not None,'naive time')
    return dt.astimezone(NY)
def one(rows):
    a,=rows
    return a
def readcsv(p):
    with p.open(encoding='utf-8-sig',newline='') as f:
        return list(csv.DictReader(f))
def disk(name):
    require(name.startswith('/Volumes/量化研究数据/计算结果/'),'source prefix')
    return ROOT/name.split('/计算结果/',1)[1]
def calendar(src):
    cal=src.read(W/'224-calendar.json','e31585b9646100b80afce83153b07e877771f74aac27d79a3bab1afe0b393d14')
    src.pin(CALENDAR,cal['calendar'])
    check=readcsv(src.pin(W/'224-calendar.csv',cal['table']))
    sessions={}
    with gzip.open(CALENDAR,'rt',encoding='utf-8-sig') as s:
        for row in csv.DictReader(s):
            d=row['session_date']
            if '2015-01-01'<=d<='2020-12-31':
                a,b=et(row['open']),et(row['close'])
                require(d==str(a.date())==str(b.date()) and d not in sessions and a<b,'session')
                sessions[d]=(a,b)
    days=list(sessions)
    require(days==sorted(days) and len(days)==1511,'calendar coverage')
    return sessions,check
def clock(sessions,check,dates,lane,day):
    days=list(sessions)
    idx=days.index(day)
    ends=list({d[:7]:d for d in days}.values())
    monthly=lane=='long'
    if monthly:
        i=ends.index(day)
        history=ends[i-12:i]
        last=days.index(ends[i+1])+1
    else:
        history=days[idx-10:idx+1]
        last=idx+3
    require(len(history)==(12 if monthly else 11) and last<len(days),'crossing embargo')
    cutoff=sessions[days[idx+int(not monthly)]][1]+timedelta(seconds=1)
    start=sessions[days[idx+(1 if monthly else 2)]][0]
    end=sessions[days[last]][0]
    row=one(r for r in dates if r['d']==day and r['lane']==lane and r['horizon']=='1')
    independent=one(r for r in check if r['observed']==day and r['group']==('month' if monthly else 'roc') and r['horizon']=='1')
    require(cutoff<start<end and independent['input_start']==history[0],'clock order')
    for t,a,b in [(cutoff,'cutoff','lock'),(start,'entry','entry'),(end,'endpoint','exit')]:
        require(t==et(row[a])==et(independent[b]),'clock mismatch '+a)
    return dict(observation=day,input_sessions=history,cutoff=cutoff.isoformat(),signal_available_at=None,
                action=start.isoformat(),expires=end.isoformat(),clock_basis='frozen_plan_only',timezone='America/New_York'),row
def read_sources(src):
    src.code('prepare.py')
    src.code('handoff.py')
    src.pin(MVP/'Framework/01-release-contract.md','f5d5d2282d9dcb161dedb91d36917b665254db24be54f1e7276a641d2c40e557')
    v=src.read(V/'运行回执.json','29cf0a5622d2e8a062cb635c65389a80d3b51a2c647319e54b97879e607db1dc')
    rules=src.read(ADM/'V4.0任务.json','a8fb72c398ce9294b27a70d26924d55fc3a1ed44ec21255d2bacd0fb82a5d0b6')
    require(rules['years']==list(range(2015,2021)) and not rules['formal'],'development only')
    src.pin(ADM/'V4.0执行手册.md',rules['manual'])
    z=src.read(Z/'开封前核对.json',rules['freeze'])
    require(not z['returns_read'] and not z['formal'] and z['grade']=='C','freeze')
    for name in ('开发段日期与分母.csv','开发段固定名单.parquet'):
        src.pin(Z/name,z['files'][name])
    y=src.read(Y/'核对.json',one(h for k,h in z['pins'].items() if k.endswith('51c484295f7d9f7b/2020/核对.json')))
    src.pin(PROJECT/'tools/金融数据中心/history_boards_v32.py',y['version'])
    require(not y['returns_read'] and not y['formal'] and not y['usable'] and y['year']=='2020','source scope')
    for name in ('月末诊断.parquet','每日诊断.parquet'):
        src.pin(Y/name,y['files'][name])
    a=src.read(ADM/'quality-v2.1-r1/许可核实/20261213-条款与账户证据.json','c531270596bb2a074c106c076a701093f0c44b92aa2ea4a6b5700ba37f9dd8d6')
    require(not a['contract_verified'] and not a['retention_confirmed'] and a['states']['A07']=='PARTIAL','review changed entitlement')
    for ref in a['source_files']:
        src.pin(disk(ref['file']),ref['sha256'])
    receipts={}
    for source in ('stocks','actions','tickers','fundamentals'):
        p=CENTRE/'02_标准化数据'/source/'20261213-r1/manifest.json'
        h=one(h for k,h in v['pins'].items() if k.endswith('/'+source+'/20261213-r1/manifest.json')) if source!='fundamentals' else 'c224e0d0465d9043c92a4d50a85ec922296b37838259e9a911a47ae208e1639c'
        md=src.read(p,h)
        require(md['table']==source and et(md['fetched']).year>2020,'snapshot receipt')
        receipts[source]={'snapshot':'20261213-r1','metadata_sha256':h,'archive_fetch':md['fetched'],'archive_complete':md['completed'],
                          'first_public_at':None,'first_received_at':None,'available_at':None,'historical_display':False,'current_display':False}
    return y,v,receipts
def panel(db,lane,day,times,den):
    monthly=lane=='long'
    path=Y/('月末诊断.parquet' if monthly else '每日诊断.parquet')
    db.execute("create or replace temp table required as select sid,ticker,scored,outlier from read_parquet(?) where d=? and lane=?",[str(Z/'开发段固定名单.parquet'),day,lane])
    fields=('mom_gap gap, m_pos pos, momentum_raw raw, mom_version version, gp_gap fiscal_gap, received_ok, null risk_status' if monthly
            else 'roc_gap gap, up_pos pos, roc_raw raw, roc_version version, null fiscal_gap, null received_ok, risk_status')
    db.execute(f"""create or replace temp table details as select sid,ticker_hint,cutoff,asof_day,identity_hint,venue_issue,
        class_block,class_alert,price_hold,x,y,{fields} from read_parquet(?) where d=? and freq=?""",[str(path),day,lane])
    require(db.execute("select count(*)=count(distinct sid) from details").fetchone()[0],'duplicate')
    rows=db.execute("""select r.sid,r.ticker,r.scored,r.outlier,t.sid,t.ticker_hint,t.cutoff,t.asof_day,t.identity_hint,t.venue_issue,
        t.class_block,t.class_alert,t.price_hold,t.x,t.y,t.gap,t.pos,t.raw,t.version,t.fiscal_gap,t.received_ok,t.risk_status
        from required r full join details t using(sid) order by r.sid""").fetchall()
    keys=set()
    states=Counter()
    ids=[]
    reasons=Counter()
    versions=set()
    for sid,hint,scored,outlier,dsid,ticker,cut,asof,ident,venue,blocked,alert,hold,x,y,gap,pos,raw,version,fg,rec,risk in rows:
        require(sid and sid not in keys and (outlier==(dsid is None)) and not(outlier and scored),'missing, duplicate, or unlisted key')
        keys.add(sid)
        key=sha(sid.encode())
        if outlier:
            ids.append(dict(id_sha256=key,scope='outside',reason='outside_original_pool',eligible=False))
            states['outside']+=1
            continue
        require(sid==dsid and hint==ticker and cut==et(times['cutoff']) and str(asof)==str(cut.astimezone(NY).date()),'attribution')
        versions.add(version)
        if raw is not None:
            require(x is not None and y is not None and x>0 and y>0 and math.isclose(y/x-1,raw/(1 if monthly else 100),abs_tol=1e-11,rel_tol=1e-10),'unit or endpoint')
            states['raw_check']+=1
        require((pos is not None)==(gap is None) and (pos is None or raw is not None),'missing field')
        states['observed']+=1
        states['single']+=int(pos is not None)
        states['common']+=int(scored)
        states['single_only']+=int(pos is not None and not scored)
        states['common_only']+=int(pos is None and scored)
        states['venue_snapshot_only']+=int(ident=='LAST_VENUE_ONLY')
        states['classification_excluded']+=int(bool(blocked))
        states['venue_issue']+=int(bool(venue))
        reasons[gap or 'numeric_diagnostic_only']+=1
        ids.append(dict(id_sha256=key,scope='observation',identity_basis=ident,venue_issue=venue,class_block=blocked,
                       class_review=alert,reason=gap,old_common_pool=bool(scored),input_screen=pos is not None,
                       risk_status=risk if not monthly else 'not_in_monthly_source',fiscal_gap=fg if monthly else None,
                       eligible=False))
    for field,original in [('observed','observed'),('outside','outside_n'),('common','scored_n')]:
        require(states[field]==int(den[original]),'denominator '+field)
    require(sum(reasons.values())==states['observed'] and len(keys)==states['observed']+states['outside'],'gap total')
    return dict(**times,rule='MOM12_1' if monthly else 'ROC10',definition=one(versions),counts=dict(states),gaps=dict(reasons),
                id_set_sha256=sha(encode(sorted(keys))),historical_picks=0,current_picks=0,method_status='unvalidated',status='blocked',
                missing=['historical_membership','historical_first_receipt','source_license','vintage_and_event_coverage']),ids
def build(enrich=None):
    storage()
    src=Sources()
    y,v,receipts=read_sources(src)
    sessions,check=calendar(src)
    dates=readcsv(Z/'开发段日期与分母.csv')
    payload={}
    summary={}
    db=duckdb.connect(':memory:',config={'threads':2,'memory_limit':'1GB','max_temp_directory_size':'0B','temp_directory':str(DATA/'tmp'),'TimeZone':'America/New_York'})
    try:
        for lane,day in DATES.items():
            times,den=clock(sessions,check,dates,lane,day)
            result,ids=panel(db,lane,day,times,den)
            if enrich:
                enrich(src,db,y,v,lane,day,times,sessions,ids,result,payload)
            summary[lane]=result
            payload[lane+'.json']=encode(dict(line=lane,observation=day,keys=ids))
    finally: db.close()
    payload['scope.json']=encode(dict(version='dev02-v1',provenance=receipts,expiration='historical_only',
        source_permission='A07_PARTIAL',same_day_signal=False,coverage_only=True,
        scopes={'historical_internal_picks':False,'current_picks':False,'raw_export':False,'licensed_vendor_display':False},
        missing=['historical_first_received_at','point_in_time_security_class_and_venue','contract_and_version','corporate_action_vintage'],
        use='仅核对历史开发段原记录、计划时钟与缺件。禁止选股、续持退出或当前展示。',
        id_join='SHA-256(UTF-8(sid))。按 lane 与 d 从开发段固定名单回查 sid。ticker 只作定位，不能证明当时代码。',
        units={'MOM12_1':'12 个连续月末 closeadj，前 1 月除以前 12 月减 1，比率。','ROC10':'11 个交易日，原值百分数除以 100 后为比率。','NATR14':'百分数，初始化、时点及复权未核，显示未知。','GP_AT':'年度直报与季度分支分开，受理不能替代公开或本地首收。'},
        exceptions=['VMD','EQ','FLL'],exception_scope='历史 1537 的开盘差异仍待核，独立保留，不据此增删本期观察键。'))
    return src,payload,summary
if __name__=='__main__':
    src,payload,summary=build()
    print(json.dumps({k:v['counts'] for k,v in summary.items()}))
    print(publish(DATA,src,payload,summary))
