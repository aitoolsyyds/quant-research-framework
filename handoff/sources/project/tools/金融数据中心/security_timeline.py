"""Versioned candidate histories for traded instruments. Unknown legal and accounting continuity stays unknown."""
from collections import Counter,defaultdict
from datetime import date,timedelta
from pathlib import Path
import tempfile
from center import M,V,read,sha,guard,check,external_output_lock
from evidence import save_new,acquisition
from governance import WORK,RULE,PLAN
from normalize import connect
from quote_check import checked_manifest
from security_sources import OUT as SOURCE,origin,parquet

SCRIPT=Path(__file__)
OUT=WORK/'证券历史区间'/sha(SCRIPT)[:16]
FILES=OUT/'候选'
TERMINAL=('mergerto','acquisitionby','bankruptcyliquidation','regulatorydelisting','voluntarydelisting')
BREAKS=('spacunitseparation','spacmerger','mergerfrom','mergerto','spinoff','spunofffrom','acquisitionby')
RULES={
'目标':'逐个永久证券标识重建代码、交易场所、合并和退市边界。隔离公司、会计主体、类股与证券。',
'范围':'D002 全主档角色及 D007 全部事件。管理人独立存放。无行情、基金、已退市、场外、历史独有事件均保留。',
'业务边界':'日期按供应商主张解释，含估算。首次覆盖日不当作首次上市，最后交易日不当作法律退市生效日。无已知时刻不授予历史资格。',
'输入':'原始字段字典、主档及行动、SEC 与交易所独立来源核对、冻结快照和供应商日期范围。',
'输出':'每个标识的主档、变动链、业务区间、观察上界、跨边界风险、证券与发行人候选、多重匹配、缺口和回查路径。',
'判断规则':'按永久证券标识区分股类。每次更名和转板按两侧记录校验。左闭右开，退市当日仍可作为末交易日候选。观察上界不推算未来。',
'核验依据':'主档对应原始角色、公司行动完整主键、SEC 公司目录和退市申报原件、交易所证券目录。禁止按现名反向补证。',
'容差':'标识、原始字符串和日期精确对照。转板估计日期仅支持待核线索，不设自动合并窗口。',
'异常分类':'缺主档、无价格、编号复用、代码重叠、变更断链、证券类别冲突、历史角色与最新主档不符、经营主体或会计前身未知。',
'修复方法':'结合原始披露证券类别、合并协议、交易所生效文件及历史身份回查，分段重验所有上下游。',
'修复边界':'不把同一 CIK 下所有股票或债券视为同一证券，不依据共用代码或合并日推定会计连续。',
'关联影响':'B03、Q03、Q04、Q09、Q14、Q19、Q22 和依据历史股票池除权及财务版本的用途。',
'独立验收':'从原始主档和事件 ZIP 重建边界和代码，核对所有源键及区间。完整覆盖后只登记部分。',
'失败恢复':'程序版本及依赖哈希隔离，按原件建新层，不改旧库。',
'完成条件':'观察区间连续且每个原主键可追溯。法律身份、历史资格和已知时间未确认继续禁用。',
'持续维护':'主体或历史关系变化时重新校验原有区间与受影响分区，保留版本差异。'}

def attach(db):
    proof=acquisition()['tables']
    inputs={t:checked_manifest(t,proof) for t in ('tickers','actions','descriptions')}
    for t,fs in inputs.items():
        db.read_parquet(list(fs),hive_partitioning=False).create_view(t)
    root=SOURCE/'原始键'
    ref=root/'来源核对.json'
    check(read(ref)['rule']==sha(SOURCE/'规则.json') and read(SOURCE/'规则.json')==origin(),'source proof')
    for name,h in read(ref)['files'].items():
        f=root/name
        check(sha(f)==h,'identity source')
        db.read_parquet(str(f),hive_partitioning=False).create_view(f.stem)
    defs=dict(db.sql("""select indicator,description from descriptions where "table"='actiontypes'""").fetchall())
    check({'initiated','listed','delisted','tickerchangeto','tickerchangefrom','exchangefrom','exchangeto',*BREAKS}<=set(defs),'definitions')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,policy=RULES,program=sha(SCRIPT),inputs=inputs,source=sha(ref),
        types=defs,hard_boundaries=list(BREAKS),terminal_hints=list(TERMINAL),directory_date='2026-11-27')

def base(db):
    db.execute("""create temp table roles as select *,nullif(regexp_extract(secfilings,'CIK=([0-9]{10})$',1),'') cik,
        case when "table"='holdings_investor' then null else 'SHARADAR:'||permaticker end security_id
        from tickers""")
    check(db.sql("""select count(distinct ticker)=count(distinct permaticker)
       and count(distinct permaticker)=count(distinct (permaticker,ticker))
       and countif(cik is null and secfilings<>'')=0 from roles where security_id is not null""").fetchall()==[(True,)],'security keys')
    db.execute("""create temp table master as with grouped as (
       select security_id,ticker,permaticker,min(cik) cik,count(distinct cik) issuers,count(distinct category) classes,
       max("table") filter("table" in ('stocks','funds')) as price_role,
       max(firstpricedate) filter("table" in ('stocks','funds')) lo,max(lastpricedate) filter("table" in ('stocks','funds')) hi,
       min(exchange) venue,count(distinct exchange) venues,min(isdelisted) retired,count(distinct isdelisted) retired_states,
       list(distinct category order by category) categories,list("table" order by "table") as source_roles
       from roles where security_id is not null group by 1,2,3),
       life as (select ticker,min(date) filter(action in ('initiated','listed')) start_at,
          max(action) filter(action in ('initiated','listed')) start_kind,
          max(contraticker) filter(action in ('initiated','listed')) first_symbol,
          count(*) filter(action in ('initiated','listed')) starts,
          min(date) filter(action='delisted') end_at,count(*) filter(action='delisted') as ends
          from actions group by 1)
       select g.*,l.* exclude(ticker),if(issuers=1,'CIK:'||cik,null) as issuer_hint,
          null::varchar company_id,null::varchar accounting_entity_id,
          case when start_kind='listed' then start_at end as listing_claim,
          count(*) over(partition by cik) as cik_size
          from grouped g left join life l using(ticker)""")
    check(db.sql("""select countif(starts is distinct from 1 or ends>1 or issuers>1 or venues>1 or retired_states>1
            or (end_at is not null and end_at<start_at)) from master""").fetchall()==[(0,)],'lifetime shape')
    db.execute("""create temp table edges as
        select a.ticker,a.date,a.action,a.name,a.contraticker,a.contraname,a.value,m.security_id,
          case when m.security_id is null then 'NO_MASTER'
               when a.date<m.start_at then 'BEFORE_START' when a.date>m.end_at then 'AFTER_LAST_TRADE'
               else 'IN_CLAIM' end as phase, null::timestamptz known_from,null::timestamptz known_to
        from actions a left join master m using(ticker)""")
    check(db.sql("""select count(*)=(select count(*) from actions) and
       count(*)=count(distinct (date,action,ticker,name,contraticker,contraname)) from edges""").fetchall()==[(True,)],'all actions')
    for stem in ('tickerchange','exchange'):
        check(not db.execute("""select 1 from edges where action in (?,?) group by ticker,date
          having count(*)<>2 or count(distinct action)<>2 limit 1""",[stem+'from',stem+'to']).fetchall(),'unpaired '+stem)

def periods(db):
    events=defaultdict(lambda:defaultdict(dict))
    for ticker,dt,kind,code,venue in db.sql("""select ticker,date,action,contraticker,contraname from edges
              where phase='IN_CLAIM' order by ticker,date,action""").fetchall():
        if kind.startswith('tickerchange') or kind.startswith('exchange') or kind in BREAKS:
            events[ticker][dt][kind]=code if kind.startswith('tickerchange') else venue
    for sid,t,lo,end,initial,cap,last,classes,venue in db.sql("""select security_id,ticker,start_at,end_at,first_symbol,hi,retired,classes,venue
                from master order by security_id""").fetchall():
        # Unpriced historic roles can have an observed start and no known end. Never extrapolate them to today.
        upper=end or cap
        if not upper or upper<lo:
            continue
        stop=(date.fromisoformat(upper)+timedelta(days=1)).isoformat()
        ev=events[t]
        switches=[x for x in sorted(ev) if 'exchangefrom' in ev[x]]
        market=ev[switches[0]]['exchangefrom'] if switches else None
        symbol=initial
        cuts=sorted(set([lo,stop]+[d for d in ev if lo<=d<stop]))
        epoch=0
        bad_symbol=False
        bad_venue=False
        for start,finish in zip(cuts,cuts[1:]):
            row=ev.get(start,{})
            flag=[]
            if 'tickerchangefrom' in row:
                if symbol!=row['tickerchangefrom'] and not (lo==start and symbol==row['tickerchangeto']):
                    bad_symbol=True
                    flag.append('SYMBOL_BREAK')
                symbol=row['tickerchangeto']
            if 'exchangefrom' in row:
                if market!=row['exchangefrom']:
                    bad_venue=True
                    flag.append('VENUE_BREAK')
                market=row['exchangeto']
            transitions=sorted(set(row)&set(BREAKS))
            if transitions:
                epoch+=1
            if classes>1:
                flag.append('CLASS_CONFLICT')
            yield dict(security_id=sid,ticker=t,symbol_hint=symbol,exchange_hint=market or '',
                venue_evidence='CHANGE_PAIR' if market else 'LAST_VENUE_ONLY',last_venue=venue,valid_from=start,valid_to=finish,
                report_end='EVENT' if finish<stop else 'LAST_TRADE' if end else 'OBSERVATION_CAP',
                known_from='',known_to='',company_id='',accounting_entity_id='',source_version=V,
                transition='|'.join(transitions),segment=str(epoch),issue='|'.join(flag),
                symbol_gap=str(int(bad_symbol)),market_gap=str(int(bad_venue)),eligible='NO')

def expanded(db,day):
    db.execute("""create temp table collisions as select a.security_id sid,b.security_id other,a.symbol_hint symbol,
       greatest(a.valid_from,b.valid_from) lo,least(a.valid_to,b.valid_to) hi
       from periods a join periods b on a.symbol_hint=b.symbol_hint and a.security_id<b.security_id
       and a.valid_from<b.valid_to and b.valid_from<a.valid_to""")
    db.execute("""create temp table candidates as select r.accession,r.form,r.issuer_cik,r.class_text,r.class_hint,r.filing_date,
       r.signature_date,r.accepted_utc,r.signature_date>r.filing_date as date_warning,m.security_id,m.ticker,m.categories,m.cik_size,
       m.end_at,m.venue,m.start_at,datediff('day',m.end_at::date,r.filing_date::date) as gap_days,
       case when m.security_id is null then 'NO_CIK' when m.cik_size>1 then 'MULTIPLE'
            else 'ONE_ISSUER_CANDIDATE' end disposition, false as assignable
       from removal r left join master m on r.issuer_cik=m.cik""")
    db.execute("""create temp table directory_check as
       with covered as (select * from periods where valid_from<=? and valid_to>?),
       seen as (select * from directory where test_issue='N')
       select d.directory,d.record_line,d.symbol,d.etf,d.market,d.display,p.security_id,p.ticker,p.symbol_hint,p.exchange_hint,
          p.venue_evidence,p.symbol_gap,p.market_gap,m.cik,m.categories,m.classes,
          case when d.symbol is null then 'NO_EXACT_DIRECTORY_SYMBOL'
             when p.security_id is null then 'NO_EXACT_SPAN_SYMBOL' else 'SYMBOL_ONLY' end as result
       from seen d full join covered p on p.symbol_hint=d.symbol left join master m on p.security_id=m.security_id""",[day,day])
    db.execute("""create temp table company_check as
       with edges as (select * from directory_check where symbol is not null)
       select c.company_ordinal,c.cik as company_cik,c.exchange,c.symbol as company_symbol,
       e.directory,e.record_line,e.security_id,e.cik as issuer_cik,e.classes,e.symbol_gap,e.market_gap,
       case when c.company_ordinal is null then 'NO_COMPANY_SYMBOL' when e.record_line is null then 'NO_DIRECTORY_SYMBOL'
           when e.cik is null then 'NO_MASTER_CIK' when c.cik<>e.cik then 'CIK_CONFLICT'
           else 'SYMBOL_AND_CIK_HINT' end grade
       from company c full join edges e on e.symbol=c.symbol""")
    check(db.sql("""select count(distinct accession)=(select count(*) from removal)
               and countif(assignable)=0 from candidates""").fetchall()==[(True,)],'source loss')
    check(db.sql("""select count(distinct (directory,record_line)) filter(record_line is not null)=(select count(*) from directory where test_issue='N')
           and count(distinct company_ordinal)=(select count(*) from company) from company_check""").fetchall()==[(True,)],'official snapshot keys')

def materialize(db,folder,day):
    base(db)
    db.execute("""create temp table restrictions as select security_id,
          case when price_role is null then 'UNPRICED'
               when lo<>start_at then 'PRICE_START_DIFF'
               when (end_at is null and retired='Y') or (end_at is not null and (retired<>'Y' or end_at<>hi))
                 then 'PRICE_END_DIFF' else 'RANGE_ONLY' end as reason from master""")
    parquet(db,folder,'periods',periods(db))
    expanded(db,day)
    totals={}
    for table in ('roles','master','edges','restrictions','collisions','candidates','directory_check','company_check'):
        p=folder/(table+'.parquet')
        db.execute('copy '+table+' to ? (format parquet,compression zstd)',[str(p)])
        db.read_parquet(str(p),hive_partitioning=False).create_view('test_read',replace=True)
        for a,b in [(table,'test_read'),('test_read',table)]:
            check(not db.sql('select * from '+a+' except all select * from '+b+' limit 1').fetchall(),'readback '+table)
        totals[table]=db.sql('select count(*) from '+table).fetchall()[0][0]
    for table,col in [('restrictions','reason'),('edges','phase'),('directory_check','result'),('company_check','grade')]:
        totals[col]=dict(db.sql('select '+col+',count(*) from '+table+' group by 1').fetchall())
    totals['forms']=dict(db.sql('select disposition,count(distinct accession) from candidates group by 1').fetchall())
    totals['segments']=dict(zip(['pieces','securities','codes','symbol_breaks','market_breaks','boundaries','flagged'],
        db.sql("""select count(*),count(distinct security_id),count(distinct symbol_hint),
            countif(contains(issue,'SYMBOL_BREAK')),countif(contains(issue,'VENUE_BREAK')),
            countif(transition<>''),count(distinct security_id) filter(issue<>'') from periods""").fetchall()[0]))
    return totals

def run():
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:
        cfg=attach(db)
        policy=save_new(OUT/'范围.json',cfg)
        if not FILES.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                folder=Path(tmp)
                result=materialize(db,folder,cfg['directory_date'])
                check(cfg['program']==sha(SCRIPT),'code changed')
                save_new(folder/'区间.json',dict(binding=policy,counts=result,files={p.name:sha(p) for p in folder.glob('*.parquet')},
                    eligible=False,applied=0,restrictions='历史关系只供查证。变动发生日期未证明当时已知，切勿用最新证券类别补全历史。'))
                folder.rename(FILES)
        p=FILES/'区间.json'
        check(read(p)['binding']==policy and all(sha(FILES/k)==v for k,v in read(p)['files'].items()),'readback')
        print(sha(p),read(p)['counts'])
if __name__=='__main__':
    with external_output_lock(M/'证券历史区间.lock'):
        run()
