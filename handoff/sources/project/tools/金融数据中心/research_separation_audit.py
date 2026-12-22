from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from research_post_separation import REPORT as POST,W,EV,WIN,FIL,SRC,LEDGER,BRANCH,csv,gzip,CAL,sources
from research_separation_filings import ROOT,DOCS,TARGETS,lookup
from research_unit_quotes import HISTORY,open_archive,OLDEST,LATEST,archives,STOCKS
from research_unit_usage import REPORT as LIMIT
from collections import defaultdict
from bisect import bisect_left,bisect_right
DEST=OUT/'独立核对拆分后的使用限制'
REPORT=DEST/'试算输入范围与两版行情回查.json'
POLICY=dict(BASE,目标='独立验证发行人日期与日期前旧输入，重新从双价原行筛查，查漏补缺，判断两版缺价与分桶缺行的区别。',
 范围='本版拆分后所有交易日、旧值端点、全部递推范围、旧新两版更名缺行、三类试算依赖。原有复验与新增严格去重。',
 输入='独立原始行情、SEC正文、两个供应商版本和旧日期日历及真实批次。',
 判断规则='独立重建交易日和日线分类。普通股研究引用实际开始日前的价格记F，仅限该试算用途。单位报价重合但无法定性记待核，保留既有递推冲突。价格一致不推及成交量。',
 业务边界='原件的发行人日期仅作事后核验，不作历史入池依据。旧试算限制不修改原行情或批准发布。后续版本中无可溯源对应的资料不得复用。',
 容差='原始日线与价格、日期、代码、零基原始位置逐个确认。原始文件与归档层相同不能算两家来源。',
 输出='全量交叉统计、旧普通股用途限制、两版更名对账、双报价比对、漏查位置和独立复验差集。',
 独立验收='原始日历逐个区间生成预期键；CSV复核双价，实际位置与还原两版复核，单独核对递推前缀和历史限制。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(EV,'f17dec79f0b26965639285173b9cdf1cdfe835ea18a0e29d4c5ea113cae7befd',
       [('全期拆分','events0'),('用途全键','mapped'),('原始事件','acts0')]),
      (FIL,'e6945400d48df08c34d364d574160b4f6e3b5bdaa307ce8fe4ac5f39f2f2a4d3',
       [('分拆原文','proof'),('双时间','clock0'),('观察时点','obs'),('两日双价','focus')]),
      (W,'7d22f6a7748f42b84ef8028eda6afc3e34ae5cdc34e2e571e09731f1150b5d24',
       [('端点','legs'),('有值核查','tier'),('递推前缀','pref'),('原始价格','oldpx')]),
      (LIMIT,'ed1dddb3ee2449d769294d031b5070b4a278691e2c2883c5a2b96295012f0209',[('递推股类限制','lim')]),
      (WIN,'a777699527390bcd6e244a7f4d8289f525fd5329f9a7bad257a385d42a5d50f6',[('复验并集','priorq')]),
      (POST,'8bd1850a3292122dbe7eede9e7cd54f2bdf1309265c380c9ffac251f1fb4f0f6',
       [('全段核查','panel0'),('独立日线','ref0'),('待核报价','alerts0'),('位置依赖','used0'),('复验并集','merged'),('用途影响','imp')])])
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name);return p
    ref=read(POST)['source'];prior=read(W)['source']
    with gzip.open(pin(CAL,ref[str(CAL)]),'rt') as f:days=[a['session_date'] for a in csv.DictReader(f)]
    total=0
    actual={i:ds for i,ds in q("select event_line,list(dt order by dt) from panel0 group by event_line").fetchall()}
    for x,a,b in q('select event_line,start0,hi from events0').fetchall():
        ds=days[bisect_left(days,max(a,'2014-01-01')):bisect_left(days,min(b,'2026-01-01'))]
        check(ds==actual.pop(x,[]),'交易日差集');total+=len(ds)
    check(total==491055 and not actual,'时段')
    docs=dict(DOCS)
    for rel,h,t,pos,at,s,u,d,k,stamp in q('select rel,digest,phrase,position0,symbol_pos,historical,unit0,stated,evidence0,accepted from proof').fetchall():
        p=pin(ROOT/rel,h);text=clean(p.read_text())
        check(h==docs[rel] and text[pos:pos+len(t)]==t and text[at:at+len(u)]==u,'发行人原文')
        if k=='CONFIRMED':
            check(stamp[:10]>d and datetime.strptime(t.split(' on ')[-1],'%B %d, %Y').date().isoformat()==d,'事后首日')
        if k=='ANNOUNCED':check(stamp[:10]<d,'事前线索')
    for key in [SRC/'范围.json',LEDGER]:pin(key,ref[str(key)])
    for lane in ['price188','month56','price77']:
        paths=[x['output']['path'] for x in read(SRC/'范围.json')['files'].values() if x['lane']==lane]
        db.read_parquet([str(pin(Path(k),ref[k])) for k in paths],hive_partitioning=False).create_view(lane)
    cache=defaultdict(dict)
    for s,d,line,c,v in q('select sym,dt,line0,c,v from ref0').fetchall():cache[s][line]=(d,c,v)
    for s,keyed in cache.items():
        p=BRANCH/'raw/kibot/raw'/(s+'.csv')
        with pin(p,ref[str(p)]).open() as f:
            for n,line in enumerate(f,1):
                if n not in keyed:continue
                dt,c,v=keyed.pop(n);r=line.strip().split(',')
                check(r[0]==dt[5:7]+'/'+dt[8:]+'/'+dt[:4] and [c,v]==r[-2:],'独立日线')
        check(not keyed,'漏读')
    ix=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    mp=Path(read(pin(ix,prior[str(ix)]))['price']['path']);p=Path(read(pin(mp,prior[str(mp)]))['source']['path'])
    pin(p,prior[str(p)])
    q("""create temp table sourcepx as select file_row_number pos,ticker symbol0,date::varchar dt,open::double o,high::double h,
        low::double l,close::double c,closeunadj::double raw0,closeadj::double adjusted,volume::double v
        from read_parquet(?,file_row_number=true) where ticker in ('BKHA','MACI') or
          file_row_number in (select pos from panel0 where pos is not null union select pos from oldpx)""",[str(p)])
    pin(HISTORY/'stocks/清单.json','46a2fb1f64b5c76c6c5a9828d58b250c5e80c7bb4ef32e7425d751621fb16307')
    pin(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')
    check(set(archives('stocks'))=={OLDEST,LATEST},'版本')
    open_archive(db,'stocks',OLDEST)
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    def same(a,b):
        check(not q(f'(({a}) except all ({b})) union all (({b}) except all ({a})) limit 1').fetchall(),'双向 '+a[:55])
    check(facts("""select count(*),countif((p.original,p.dt,p.raw0,p.open,p.high,p.low,p.close,p.vol)
       is distinct from (s.symbol0,s.dt,s.raw0,s.o,s.h,s.l,s.c,s.v)) from panel0 p left join sourcepx s using(pos)
       where p.pos is not null""")==[[490277,0]],'分桶')
    check(facts("""select count(*),countif((p.ticker,p.dt,p.raw0,p.closeadj) is distinct from (s.symbol0,s.dt,s.raw0,s.adjusted))
       from oldpx p left join sourcepx s using(pos)""")==[[34698,0]],'旧引用')
    q("""create temp table aliases as select p.id,p.dt,p.share0,p.ticker,s.pos,s.v before_v,x.volume::double after_v,
       a.lastupdated::varchar prior_update,x.lastupdated::varchar current_update,
       (s.o,s.h,s.l,s.c,s.adjusted,s.raw0,s.v)=(a.open::double,a.high::double,a.low::double,a.close::double,a.closeadj::double,a.closeunadj::double,a.volume::double) old_ok,
       (s.o,s.h,s.l,s.c,s.adjusted,s.raw0)=(x.open::double,x.high::double,x.low::double,x.close::double,x.closeadj::double,x.closeunadj::double) bars_agree,
       s.v<>x.volume::double changed,(s.v=0)<>(x.volume::double=0) zero_changed,false eligible
       from panel0 p join sourcepx s on s.symbol0=p.share0 and p.dt=s.dt join archive_rows a on a.ticker=s.symbol0 and a.date=p.dt
       join base_archive x on x.ticker=p.ticker and x.date=p.dt where p.pos is null""")
    same("select id,dt from panel0 where pos is null","select id,dt from aliases where old_ok")
    check(facts("""select count(*) from (select distinct a.ticker from aliases a join acts0 b on a.ticker=b.ticker and b.k='tickerchangefrom'
       and b.sym=a.share0 and b.dt='2026-11-23')""")==[[2]],'后续更名')
    q("""create temp table replay as select p.id,p.dt,p.unit0,p.share0,p.ticker,p.pos,p.original,p.start0,p.raw0,p.vol,u.c unit_close,s.c share_close,
       (t.o,t.h,t.l,t.c)=(u.o::double,u.h::double,u.l::double,u.c::double) ohlc_unit,
       (t.o,t.h,t.l,t.c)=(s.o::double,s.h::double,s.l::double,s.c::double) ohlc_share,
       p.raw0=a.closeunadj::double and p.raw0=x.closeunadj::double both_versions,
       p.vol=x.volume::double same_vol,false eligible
       from panel0 p join sourcepx t using(pos)
       join ref0 u on p.unit0=u.sym and p.dt=u.dt join ref0 s on s.sym=p.share0 and s.dt=p.dt
       join archive_rows a on p.original=a.ticker and p.dt=a.date join base_archive x on p.ticker=x.ticker and p.dt=x.date
       where t.raw0=u.c::double and u.c::double<>s.c::double and t.v>0 and u.v::double>0 and s.v::double>0 and not p.early_change""")
    same('select id,dt,pos from replay','select id,dt,pos from alerts0')
    q("""create temp table reverse0 as
       select x.id,r.observation_date d,'ROC10' purpose,x.dt,x.pos,r.modeled_roc_pct is not null valued
       from price188 r join replay x on x.id=split_part(r.security_id,':',2)::int and (x.dt=r.lag_day or x.dt=r.observation_date)
       union all select x.id,r.observation_date,'MOM12_1',x.dt,x.pos,r.modeled_return is not null
       from month56 r join replay x on x.id=split_part(r.security_id,':',2)::int and
         datediff('month',x.dt::date,r.observation_date::date) between 1 and 12
         and list_contains(r.source_row_ids,x.pos)
       union all select x.id,r.observation_date,'NATR14',x.dt,x.pos,r.modeled_natr_pct is not null
       from price77 r join replay x on x.id=split_part(r.security_id,':',2)::int and r.seed_date<=x.dt and r.observation_date>=x.dt""")
    same('from reverse0','select id,d,purpose,dt,pos,valued from used0')
    same('select id,d,purpose from merged','select id,d,purpose from priorq union select id,d,purpose from reverse0')
    q("""create temp table controls as with actual as (
       select l.id,l.d,l.purpose,c.historical,c.stated,c.confirmed_at,min(l.dt) first_used,
        countif(l.dt<c.stated) pre_count,countif(l.dt>=c.stated and l.dt<c.start0) concurrent_n
       from legs l join clock0 c on l.id=c.id and c.confirmed_at is not null group by all)
       select a.*,case when pre_count>0 then 'F' else 'P' end class_state,false eligible from actual a""")
    q("""create temp table decisions as with s as (
       select t.id,t.d,t.purpose,t.route0,t.event_line,t.ku,t.ks,t.zeros0,c.pre_count,c.confirmed_at,
         case when t.purpose='NATR14' then l.class_state when c.class_state='F' then 'F'
           when t.early_change then 'E' else 'P' end input_state,
         case when l.id is not null then 'EXISTING_RECURSION_REVIEW'
          when c.class_state='F' then 'BEFORE_COMMON_START'
          when t.early_change then 'IDENTITY_CONFLICT' when t.ku>0 and t.ks>0 then 'BOTH_CLASS_HINTS'
          when t.nx>0 then 'LATER_CODE' else 'CLASS_UNVERIFIED' end reason0,false eligible
       from tier t left join controls c using(id,d,purpose)
       left join lim l on t.id=l.id and t.d=l.d and t.purpose='NATR14')
       select * from s""")
    same('select id,d,purpose from mapped where valued','select id,d,purpose from decisions where input_state is not null')
    check(facts("""select count(*),countif(t.n<>l.prefix_sessions or t.nu<1 or l.seed<>r.seed0) from tier t
       join lim l using(id,d) join pref r on t.id=r.id and t.d=r.dt where t.purpose='NATR14'""")==[[12028,0]],'种子')
    return dict(aliases=facts('select share0,ticker,count(*),countif(changed),countif(zero_changed),countif(bars_agree) from aliases group by all order by 1'),
      controls=facts("select historical,purpose,count(*),countif(class_state='F') from controls group by all order by 1,2"),
      prior=facts('select purpose,input_state,reason0,count(*) from decisions group by all order by 1,2,3'),
      review=facts('select count(*),countif(both_versions),countif(ohlc_unit),countif(ohlc_share),countif(not same_vol) from replay'),
      reverse=facts('select purpose,count(*),count(distinct(id,d)),countif(valued) from reverse0 group by 1 order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('更名双版','aliases','id,dt'),('独立行情重查','replay','id,dt'),('位置反查','reverse0','id,d,purpose,dt'),('普通股用途限定','controls','id,d,purpose'),('有值状态','decisions','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
