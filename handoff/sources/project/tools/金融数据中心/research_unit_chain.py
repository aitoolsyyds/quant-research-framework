"""Index unit-to-share events separately from ticker handoffs and independent class hints."""
import re
from collections import Counter
from research_same_day import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
    connect,VERSION,TemporaryDirectory,persist,inputs)
from research_product_risk import REPORT as PRIOR,POLICY as BASE
from research_delivery_check import raw
from form13_list_check import OUT as LIST,RAW,parse_text
from holding_identity import valid
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'单位分离与股类'
REPORT=DEST/'分离事件与独立类别.json'
POLICY=dict(BASE,目标='从全部证券主动查单位分离，定位分离前行情和分离后另一个证券沿用同码。用季度证券清单复核产品类别。',
 范围='D007全历史显式分离；另查2014年至2026年1月2日同日同码转移和U尾改码。独立类别取2020至2025年24季官方定宽表，异常季度单列。',
 输入='全历史主档、历史代码区间、公司行动、SEC季度证券清单原件及双格式核对。编号与名称不进入输出，仅保存来源位置。',
 判断规则='必须对应同一编号且旧代码左段结束、新代码右段开始。原始上市即分离没有历史段。代码被另一个编号沿用时另记对手，不跨编号拼接。无显式分离标记不推断产品事实。',
 输出='事件、交易所与申报线索、每期每个主档标识对应原始表位置与类别线索。证据仅用于本机和T7，不自动上传。',
 业务边界='季度活跃仅作期末佐证。即便编号唯一仍须核有效期。多解、已删除、无代码、清单争议均保留。历史当日可知未证明。',
 核验依据='D007公司行动和D002主档的原始CSV序号从含表头1计，SEC无表头正文从1计。分离与并购不同。',
 独立验收='直接反查公司行动完整包及交易日，逐季核原始定位、类别、重复和未命中。以代码沿用、上市即分离为反例。',
 完成条件='每个显式事件、研究期补充线索与全部证券季度映射有回查依据。无静默填补。')
def load(db):
    pins=inputs(db)
    def add(p,h):
        check(sha(p)==h,'来源变化 '+p.name);pins[str(p)]=h
    add(PRIOR,'45148ac9c99421fd680ee6015247a163e051330f676df487c140677491c5bb73')
    for t,name in [('product','产品来源'),('examples','单位对照')]:
        p=PRIOR.parent/(name+'.parquet');add(p,read(PRIOR)['files'][p.name]);db.read_parquet(str(p)).create_view(t)
    ref=LIST/'逐季检查.json';add(ref,'4530c3a4ac4b0f8e0b704224c2746cacdefd4b956f75a2c9403a794501a5f50a')
    add(LIST/'依据.json',read(ref)['binding'])
    q=db.execute
    master=[]
    for n,r in enumerate(raw('tickers'),2):
        if r['table']!='stocks':continue
        keys=r['cusips'].split()
        check(len(set(keys))==len(keys) and all(map(valid,keys)),'主档标识')
        for j,k in enumerate(keys or [None],1):master.append((int(r['permaticker']),n,j,k,len(keys)))
    q("""create temp table ids as select *,if(code is null,0,count(*) over(partition by code)) owners
      from (select unnest(?) id,unnest(?) source_line,unnest(?) slot,unnest(?) code,unnest(?) codes)""",
      [list(v) for v in zip(*master)])
    q("""create temp table quarters(period varchar,quarter_end varchar,review boolean)""")
    q("""create temp table ref(period varchar,line_no int,code varchar,removed boolean,hint varchar)""")
    periods={}
    for k,row in read(ref)['periods'].items():
        if not '2020'<=k<'2026':continue
        for name,h in row['files'].items():add(RAW/name,h)
        body=parse_text(RAW/(k+'.txt'))
        check(len(body)==row['text_rows'] and not row['number_collisions'] and not row['option_rows'],'季度')
        periods[k]=row['flags']
        q("insert into quarters values (?,?,?)",[k,row['period'],bool(row['flags'])])
        block=[]
        for n,c,star,name,t,flag,_ in body:
            a=set(re.findall('[A-Z]+',t.upper()))
            hint='UNIT' if a&{'UNIT','UNITS','UT','UTS'} else 'WARRANT' if t.startswith('*W') or a&{'WTS','WT','WARRANT','WARRANTS'} else 'DEPOSITARY' if a&{'ADR','ADS','DEPOSITARY','SPONSORED'} else 'OTHER'
            block.append((n,c,flag=='*D*',hint))
        q('insert into ref select ?,unnest(?),unnest(?),unnest(?),unnest(?)',[k,*[list(x) for x in zip(*block)]])
    check(len(periods)==24,'季度数')
    q("""create temp table evidence as select i.id,i.source_line,i.slot,i.codes,i.owners,p.period,p.quarter_end,
        p.review,r.line_no,r.hint,r.removed,case when p.review then 'QUARTER_REVIEW' when i.code is null then 'NO_ID'
        when r.code is null then 'NO_LINE' when r.removed then 'DELETED' when i.owners!=1 then 'MULTIPLE_SECURITY'
        when i.codes!=1 then 'MULTIPLE_CODE' else 'SINGLE_HINT' end status,false eligible
        from ids i cross join quarters p left join ref r on r.period=p.period and i.code=r.code""")
    check(q("select count(*),count(distinct(id,slot,period)),count(distinct id) from evidence").fetchall()
        ==[(24*len(master),24*len(master),21092)],'全主档')
    return pins,periods
def chain(db):
    q=db.execute
    actions=[(n,a['date'],a['ticker'],a['contraticker']) for n,a in enumerate(raw('actions'),2) if a['action']=='spacunitseparation']
    q("""create temp table split as select unnest(?) source_line,unnest(?) d,unnest(?) ticker,unnest(?) prior_sym""",
       [list(v) for v in zip(*actions)])
    q("""create temp table transitions as with shifts as (
       select m.permaticker::int id,m.ticker,m.cik,m.lo first_price,
       j.lo d,j.sym new_sym,i.sym before_sym,i.lo start_day,
       s.source_line,coalesce(s.prior_sym,i.sym) prior_sym from intervals j
       join master m on m.permaticker=j.id and m.price_role='stocks'
       left join intervals i on i.id=j.id and i.hi=j.lo and i.sym<>j.sym
       left join split s on s.ticker=m.ticker and s.d=j.lo
       where s.source_line is not null or (i.id is not null and j.lo between '2014-01-01' and '2026-01-02'))
       select a.*,z.id other_id,z.hi other_end,n.cik other_cik,
       case when source_line is not null and d=first_price then 'FIRST_DAY'
        when source_line is not null then 'DOCUMENTED'
        when z.id is not null and ends_with(a.prior_sym,'U') and n.cik=a.cik then 'PAIRED_REVIEW'
        when z.id is not null then 'OTHER_HANDOFF'
        when a.prior_sym=a.new_sym||'U' then 'SUFFIX_REVIEW'
        else 'NAME_ONLY' end status,false eligible
       from shifts a left join intervals z on z.sym=a.prior_sym and z.lo=a.d and z.id<>a.id
       left join master n on n.permaticker=z.id and n.price_role='stocks'""")
    check(q("""select count(*),count(distinct source_line),countif((before_sym is distinct from prior_sym and d<>first_price)
       or (d=first_price and start_day is not null) or new_sym=prior_sym) from transitions
       where source_line is not null""").fetchall()==[(1422,1422,0)],'显式分离区间')
    check(not q("""select * from transitions t where source_line is not null and (not exists
        (select 1 from acts a where a.date=t.d and a.ticker=t.ticker and a.action='tickerchangefrom' and a.contraticker=t.prior_sym)
        or not exists (select 1 from acts a where a.date=t.d and a.ticker=t.ticker and a.action='tickerchangeto' and a.contraticker=t.new_sym))""").fetchall(),'代码对')
    check(not q("select 1 from transitions group by id,d having count(*)<>1").fetchall(),'重复')
    q("""create temp table linked as with parts as (
       select id,d boundary,id owner_id,prior_sym sym,start_day lo,d hi,status,'BEFORE' side0
       from transitions where start_day is not null and status in ('DOCUMENTED','PAIRED_REVIEW','SUFFIX_REVIEW')
       union all select id,d,other_id,prior_sym,d,other_end,status,'AFTER' from transitions
       where other_id is not null and status in ('DOCUMENTED','PAIRED_REVIEW'))
       select p.*, exists(select 1 from product x where x.id=p.owner_id and x.sym=p.sym and x.lo=p.lo
          and x.hi=p.hi and x.product_hint='UNIT') market_unit,
       exists(select 1 from examples x where x.id=p.owner_id and x.sym=p.sym and x.lo=p.lo and x.hi=p.hi) filing_example,
       count(distinct e.period) filter(where e.status='SINGLE_HINT' and e.hint='UNIT') unit_quarters,
       count(distinct e.period) filter(where e.status='MULTIPLE_CODE' and e.hint='UNIT') possible_quarters,
       count(distinct e.period) filter(where e.status='SINGLE_HINT' and e.hint<>'UNIT') different_quarters,false eligible
       from parts p left join evidence e on p.owner_id=e.id and p.lo<=e.quarter_end and e.quarter_end<p.hi
       group by p.id,p.boundary,p.owner_id,p.sym,p.lo,p.hi,p.status,p.side0""")
    check(not q('select 1 from linked group by owner_id,lo,hi,sym having count(*)<>1').fetchall(),'区间多解')
    return [list(r) for r in q("""select status,side0,count(*),countif(market_unit),countif(filing_example),
       countif(unit_quarters>0),countif(possible_quarters>0),countif(different_quarters>0)
       from linked group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,periods=load(db);stats=chain(db)
        files=persist(db,Path(tmp),[('季度类别定位','evidence','period,id,slot'),('迁移线索','transitions','id,d'),
          ('两侧代码区间','linked','owner_id,lo,hi,sym')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['status','side','n','market','case','single','possible','different'],
           periods=periods,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
