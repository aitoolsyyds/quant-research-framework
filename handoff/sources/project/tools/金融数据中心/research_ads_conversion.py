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
from research_product_patch import init as prepare,REPORT as PREV,sources
from sec_unit_label_dates import LABEL
from sec_class_ledger import ROOT,lookup
from symbol_effective import RAW,valid,clean as flatten
DEST=OUT/'存托凭证转换'
REPORT=DEST/'股类转换与历史观察.json'
POLICY=dict(BASE,目标='同代码跨股类时按交易所公告确认换股比例和市场日，逐一回查旧用途的实际输入。',
 范围='CNTB、RCEL、IXHL，历史决策日及窗口全列，保留转换前、经过生效日、调整日和已转换对照。',
 输入='交易所公告、SEC 主件、供应商公司行动与日线、原候选试算四组528批、标签时钟、旧复验集合。',
 判断规则='交易所生效日决定市场标识，发行人法律实施日与首个正量报价分别保留。实际跨期、零量端点和窗口内零量分开，申报期间不推断经济主体。先核基础股类，再按窗口判影响。',
 输出='原件绑定、三个边界的报价、用途、实际价格引用、标签日期和复验增量。无到达证据不做历史放行。',
 容差='市场日期和股数整数精确相符，前后报价复权乘数用价格交叉乘积绝对误差小于百万分之一验算。零量沿用不视为真实成交。',
 独立验收='从公告与申报原件交叉核对，从交易日轴、原数值文件独立查输入及窗口，不把跨期直接判定为算错。')
EVENTS=[
 ('RCEL',110504,'ECA2020-117','053792107','05380C102','2020-06-30','2020-06-30',5,'1762303/000119312520183429/d75062d8k12b.htm','for every 5 ADSs held','five (5) ADS held'),
 ('IXHL',638232,'ECA2023-684','45333L106','45333F109','2023-11-28','2023-11-30',4,'1873875/000121390023091083/ea189032-8k_incannex.htm','for every 4 ADSs held','four (4) ADS held'),
 ('CNTB',634481,'ECA2025-485','207523101','G23549101','2025-09-02','2025-09-03',1,'1835268/000119312525200186/d94748dposam.htm','exchanged for Ordinary Shares at a one-for-one ratio','every One (1) ADR held')]
def init(db):
    pins=prepare(db)
    sources(db,pins,[(PREV,'89545bd60d0c6954d5e2132a7e3e2d494e8e474ac250e2e6018ebef2420f4d1b',[('复验并集','queue0')]),
        (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')])])
    check(sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0' and sha(PACKAGE)==read(RECEIPT)['digest'],'目录')
    db.execute("""create temp table events(id int,sym varchar,cik varchar,alert varchar,before0 varchar,after0 varchar,legal varchar,effective varchar,
        units int,announced varchar,filing varchar,accepted varchar,history_arrival varchar,eligible boolean)""")
    with ZipFile(PACKAGE) as z:
        for s,i,ref,a,b,l,d,n,r,ratio,clause in EVENTS:
            p=RAW/(ref+'.html');m=p.with_suffix('.json');f=ROOT/r;u=f.with_suffix(f.suffix+'.json')
            for path in [p,m,f,u,RECEIPT,PACKAGE]:
                if str(path) not in pins:pins[str(path)]=sha(path)
            check(sha(p)==read(m)['sha256'] and read(m)['url']=='https://www.nasdaqtrader.com/TraderNews.aspx?id='+ref,'公告')
            check(sha(f)==read(u)['sha256'] and read(u)['url']=='https://www.sec.gov/Archives/edgar/data/'+r,'原件')
            c=int(r.split('/')[0])
            accepted,=[v[4] for v in lookup(z,c) if v[3]==r]
            x=flatten(p.read_text(errors='replace'));y=clean(f.read_text())
            title='Equity Corporate Actions Alert #'+ref[3:].replace('-',' - ')
            issued=datetime.strptime(re.search(r'(\w+ \d{1,2}, \d{4}) '+title,x)[1],'%B %d, %Y').date().isoformat()
            datestr=lambda dt:datetime.fromisoformat(dt).strftime('%B %-d, %Y')
            check(valid(a) and valid(b) and a!=b and 'Current CUSIP: '+a+' New CUSIP: '+b+' Symbol: '+s+' ' in x and
                  clause in x and re.search(r'Effective Date: (?:Tuesday, )?'+datestr(d),x) and issued<d,'生效日或证券')
            check(ratio in y and s in y and datestr(l) in y and ('Effective Date' in y if s=='RCEL' else datestr(d) in y),'申报条款')
            db.execute('insert into events values(?,?,?,?,?,?,?,?,?,?,?,?,null,false)',[i,s,str(c).zfill(10),ref,a,b,l,d,n,issued,r,accepted])
    from research_span import STOCKS
    paths={k:v for k,v in read(STOCKS)["files"].items() if "year=2019/" in k}
    check(paths and all(sha(Path(k))==h for k,h in paths.items()),"补前期对照");pins.update(paths)
    db.read_parquet(sorted(paths),hive_partitioning=False).create_view("earlybars")
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table price0 as select e.id,e.sym,date dt,volume::double vol,close::double split_close,closeadj::double adj_close,
       closeunadj::double raw_close,lag(closeunadj::double) over(partition by e.id order by date) prev_raw
       from (from bars union all by name from earlybars) join events e on ticker=sym""")
    q("""create temp table borders as with bound as (
       select e.*,max(dt) filter(where dt<legal and vol>0) left0,min(dt) filter(where dt>=effective and vol>0) right0
        from events e join price0 using(id,sym) group by all)
       select b.*,p.dt,p.vol,p.split_close,p.adj_close,p.raw_close,p.prev_raw,
        p.vol=0 and p.raw_close=p.prev_raw carry0,split0.date provider_date,split0.value split_ratio,adr.value adr_ratio
       from bound b join price0 p using(id,sym)
       left join acts split0 on b.sym=split0.ticker and split0.action='split' and split0.date between left0 and right0
       left join acts adr on b.sym=adr.ticker and adr.action='adrratiosplit' and adr.date between left0 and right0
       where p.dt between left0 and right0""")
    check(facts("""select count(*) from borders a join borders b using(id) where a.dt=a.left0 and b.dt=b.right0 and
        abs(a.split_close*b.raw_close-b.split_close*a.raw_close*a.units)<0.000001
        and ((a.units=1 and a.split_ratio is null) or a.split_ratio::decimal(12,8)*a.units=1)""")==[[3]],'价格基数')
    q("""create temp table obs as select f.*,legal,effective,right0,units,known_from,entry,exit_day,enter_state,exit_state,
      case when f.asof_day<legal then 'BEFORE' when f.asof_day<effective then 'TRANSITION' else 'AFTER' end phase
      from f join (select distinct id,sym,cik,legal,effective,right0,units from borders) using(id,sym,cik)
      join panel using(id,d,monthly,asof_day,cutoff_utc) join lab using(id,d,monthly)""")
    check(facts('select count(*),count(distinct (id,d,monthly)) from obs')==[[3919,3919]],'观察')
    q("""create temp table monthlist as select dt,list(dt) over(order by dt rows between 12 preceding and 1 preceding) dx
       from (select max(dt) dt from axis group by left(dt,7))""")
    q("""create temp table core as with trial as (
       select security_id sid,observation_date d,cutoff_utc,'ROC10' purpose,modeled_roc_pct is not null valued,
         [lag_day,observation_date] days0,[lag_close,current_close] vals0,[lag_source_row_id,current_source_row_id] rids,null::varchar lo0,null::varchar gap0 from price188
       union all select security_id,observation_date,cutoff_utc,'MOM12_1',modeled_return is not null,dx,closeadj,source_row_ids,null,null from month56 join monthlist on observation_date=dt
       union all select security_id,observation_date,cutoff_utc,'NATR14',modeled_natr_pct is not null,null,null,null,seed_date,first_missing_day from price77
       union all select security_id,observation_date,cutoff_utc,'GP_AT',modeled_ratio is not null,null,null,null,reportperiod,null from fiscal),
       wanted as (select *,'SHARADAR:'||id sid,unnest(if(monthly,['MOM12_1','GP_AT'],['ROC10','NATR14'])) purpose,unnest([a_state,b_state]) old_state from obs)
       select a.*,t.valued,t.days0,t.vals0,t.rids,t.lo0,t.gap0,q0.id is not null previous0
       from wanted a join trial t using(sid,d,cutoff_utc,purpose) left join queue0 q0 using(id,d,purpose,asof_day)""")
    check(facts("""select count(*),count(distinct (id,d,purpose)),countif(valued is distinct from (old_state=if(purpose='GP_AT','FINITE','PRESENT'))) from core""")==[[7838,7838,0]],'旧试算')
    q("""create temp table refs as with z as (select id,sym,d,purpose,valued,legal,effective,right0,unnest(days0) dt,
       unnest(vals0) original_price,unnest(rids) source_row from core)
       select z.*,vol,adj_close,split_close,raw_close,dt<effective pre_market,
       coalesce(dt>=legal and dt<=right0 and vol=0,false) zero_edge,dt>=legal and dt<effective transition0
       from z left join price0 using(id,sym,dt)""")
    q("""create temp table review as with spans as (
       select id,d,purpose,min(dt) start0,max(dt) end0,bool_or(zero_edge) zero_edge,bool_or(transition0) legal_gap,
        countif(original_price is not null) have0,count(*) need0
        from refs group by all)
       select c.* exclude(days0,vals0,rids),coalesce(start0,lo0) first_input,coalesce(end0,d) last_input,zero_edge,legal_gap,have0,need0,
       start0<effective and end0>=effective cross_market,
       asof_day>=effective and end0<effective old_only,
       lo0<effective and asof_day>=effective prior_period,
       (start0<effective and end0>=effective or zero_edge or legal_gap) and valued price_review
       from core c left join spans using(id,d,purpose)""")
    q("""create temp table labels as select *,asof_day<effective and coalesce(exit_day,entry)>=effective spans_market,
       entry<effective and exit_day>=effective held_across,
       exists(select 1 from borders b where b.id=o.id and b.vol=0 and b.dt in(o.entry,o.exit_day)) zero_endpoint
       from obs o""")
    return dict(events=facts("select sym,legal,effective,right0,provider_date,units,countif(carry0) from borders group by all order by 1"),
      usage=facts("""select purpose,count(*),countif(valued),countif(cross_market),countif(cross_market and valued),
        countif(zero_edge and valued),countif(old_only and valued),countif(price_review),countif(price_review and not previous0),
        countif(prior_period and valued) from review group by all order by 1"""),
      labels=facts("select count(*),countif(spans_market),countif(held_across),countif(zero_endpoint) from labels"),
      equity=facts("select phase,count(*),countif(valued) from review group by all order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('证券变更','borders','id,dt'),('旧输入','refs','id,d,purpose,dt'),('用途复查','review','id,d,purpose'),('收益日期','labels','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
