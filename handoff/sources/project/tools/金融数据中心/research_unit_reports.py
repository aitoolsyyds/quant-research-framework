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
from sec_label_union import LBL,EDGE,inputs,sources
from sec_class_prices import CAL,gzip,csv
from research_ads_conversion import REPORT as ADS
from event_tape import ROOT as CNMS,HEAD,URL
from collections import defaultdict
from datetime import date,timedelta
import zlib,base64,hashlib
DEST=OUT/'普通股早于代码切换'
REPORT=DEST/'组合单位拆分报送范围.json'
POLICY=dict(BASE,目标='从交易报送中查供应商代码切换前已经使用普通股代码的日期，核对组合单位并行情况和原观察范围。',
 范围='2015至2025发生同编号去尾U的全部相邻历史区间，代码切换日或其后首个交易日作对照，非交易日单列。另取前期申报日期差、存托转换及两侧日期。按现有1633份CNMS快照执行。',
 输入='原始FINRA日报、冻结历史交易日历、D002和D007重建的代码区间、旧用途观察与上一轮个案。',
 判断规则='保留交易日全分母。以代码和报送日精确相等、报送数量大于零认定存在报送，逐日区分未取件、未见报送、空量及正量，另查同码其他编号。市场仅作主档提示。',
 核验依据='FINRA Consolidated NMS 部分场外成交汇总。成交报告不提供全市场总量、首次交易、价格、发行人或历史首次可得时钟。',
 业务边界='只作异常发现与分层。不能根据后缀、同名正量或未报送单独认定当时身份、零成交、漏行或候选资格。非研究市场不引入训练。',
 输出='逐交易日报送原行号及量、日期覆盖、双代码情况、初步应有观察和个案证据，保留未覆盖分母。',
 独立验收='日历重建全范围，用独立原件行读取复验正量和未命中，历史观察双向核对，另核原公告及同日行情。')
# Immutable acquisition calendar, one byte per civil day from 2018-08-01.
MASK='eNrNlttuxCAMRA///9NVtxA89kDIVlotLxEB38djWmvQftfiw+bsnQ9xh7mCfI59+Y+ff9K8lp6NX/0wLj0UgXmlRfFpIu5wqoNn/eYIE/VXrCNyyWsbO+PKS1wjI6gJVXFJSJuobHi/SN6FAo29ZiIihBRmQQE7hHTxkbrLTqzVPQbxEA7KCjAzbnJRV7iuOm+Q/KAbJXbuuIBz1ajXGwyainHU7+yUCR5rW+zD7Chx4JauFAgmMFgqwbaFadT0+2oSn90P0/baHk+d4A2ifuY8Bz9JdaxJDixcGDLzmVAzrgM8D7raWqLFEjyshmk/my1TPSAlGUOAxbqOEAp/zojcjlLbi5KFW3X+dYPNMTStcnl6a+DeGupLCVpmDpzSduWC2fVLXJOjXXKdT4FL6xHhUhOCJ3/MVHs6c/Ct3ZHaKl72owCBjY2ol/G6H8zOzmHK5QaqD6zK+tSnLdxPSkejmmTkiOY4IUI1tLUbbl+0fgCLsAZi'
def available():
    days=[str(date(2018,8,1)+timedelta(days=i)) for i,f in enumerate(zlib.decompress(base64.b64decode(MASK))) if f]
    check(len(days)==1633 and hashlib.sha256(' '.join(days).replace('-','').encode()).hexdigest()=='9a63e0e7c7b8c1a0865717760448cadc33d14d0ab4cbb76cf5ce30a743bab18c','冻结日报')
    return days
def init(db):
    pins=inputs(db)
    sources(db,pins,[(EDGE,'aab0aef8152f9011f91b88eac9c9f4db910f68d429ab0e06955dac2c80d0fc75',[('日期差集','gap'),('股类交接','edges')]),
     (LBL,'fa9d3ec445b01319a52dc895e49f862c22f048f8bf1d44639e0b9c985f838285',[('应有行待核','om')]),
     (ADS,'4fc21163fd730464d38f643353256cc57936625e7a8c2165acb1c11673dcdbb6',[('证券变更','ads')])])
    check(sha(CAL)=='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14','日历')
    pins[str(CAL)]=sha(CAL)
    with gzip.open(CAL,'rt') as f:ds=[a['session_date'] for a in csv.DictReader(f)]
    q=db.execute
    q("""create temp table sessions as select dt,lag(dt) over(order by dt) prior0,lead(dt) over(order by dt) nxt,
      max(dt) over(partition by left(dt,7))=dt month_end from (select unnest(?) dt)""",[ds])
    q("""create temp table pairs as select a.id,a.sym unit0,b.sym share0,a.lo,b.lo start0,b.hi,m.ticker,m.cik,m.venue
      from intervals a join intervals b on a.id=b.id and a.hi=b.lo and a.sym=b.sym||'U' join master m on m.permaticker=a.id
      where b.lo between '2015-01-01' and '2025-12-31'""")
    q("""create temp table scope as select p.*,dt,prior0,nxt,month_end,dt>=start0 control0,dt>start0 shifted from pairs p join sessions on dt>=lo and prior0<start0 and dt<hi""")
    q("""create temp table cases as with special as (select distinct g.id,g.sym0,unnest([prev,dt,nxt]) dt,
        if(g.role0='END','TVAC',g.sym0) share0,if(g.role0='END',g.sym0,g.sym0||'U') unit0 from gap g)
        select id,sym0,dt,share0,unit0 from special union select id,sym,dt,sym,null from ads""")
    wanted=defaultdict(set)
    for dt,x,y in q("select dt,share0,unit0 from scope union select dt,share0,unit0 from cases").fetchall():
        wanted[dt].add(x)
        if y:wanted[dt].add(y)
    files=[];hits=[]
    for d in available():
        if d not in wanted:continue
        day=d.replace('-','');p=CNMS/('CNMSshvol'+day+'.txt');meta=p.with_suffix('.json')
        info=read(meta);pins[str(p)]=sha(p);pins[str(meta)]=sha(meta)
        check(info['url']==URL+p.name and info['path']==str(p) and pins[str(p)]==info['sha256'],'日报')
        lines=p.read_bytes().splitlines()
        check(lines[0]==('|'.join(HEAD)).encode() and lines[-1]==str(len(lines)-2).encode(),'头尾 '+day)
        ids=set();need={t.encode() for t in wanted[d]};prefix=day.encode()
        for n,line in enumerate(lines[1:-1],2):
            a,t,x,y,v,m=line.split(b'|')
            check(a==prefix and t and t not in ids and m and m!=b'O','报送键')
            ids.add(t)
            if t in need:
                check(all(Decimal(u.decode()).is_finite() and Decimal(u.decode())>=0 for u in [x,y,v]),'报送量')
                hits.append((d,t.decode(),n,v.decode(),m.decode()))
        files.append((d,len(ids),str(p),info['sha256']))
    q("create temp table ledger as select unnest(?) dt,unnest(?) total,unnest(?) path0,unnest(?) digest",[list(a) for a in zip(*files)])
    q("create temp table reported as select unnest(?) dt,unnest(?) sym,unnest(?) line0,unnest(?) amount,unnest(?) market",[list(a) for a in zip(*hits)])
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(r) for r in q(s).fetchall()]
    for name,target in [('scope','audit'),('cases','special')]:
        q(f"""create temp table {target} as select z.*,l.dt is not null captured,a.line0 a_line,a.amount amt,b.line0 b_line,b.amount unit_amt,
            coalesce(a.amount::decimal(32,10)>0,false) has_share,coalesce(b.amount::decimal(32,10)>0,false) has_unit,
            (select count(distinct i.id) from intervals i where i.id<>z.id and i.sym=z.share0 and z.dt>=i.lo and z.dt<i.hi) other_ids,false eligible
            from {name} z left join ledger l on l.dt=z.dt left join reported a on a.dt=z.dt and a.sym=z.share0
            left join reported b on b.dt=z.dt and b.sym=z.unit0""")
    q("""create temp table keys0 as with day0 as (select *,unnest(if(month_end,[false,true],[false])) monthly from audit
        where not control0 and has_share)
        select a.id,a.share0,a.unit0,a.dt asof_day,if(a.monthly,a.dt,a.prior0) d,a.monthly,a.ticker,a.venue,a.other_ids,
        a.has_unit,p.id is not null in_panel,o.id is not null in_prior,p.a_state,p.b_state,p.known_from,false eligible
        from day0 a left join panel p on (a.id,a.dt,a.monthly)=(p.id,p.asof_day,p.monthly)
        left join om o on (a.id,a.dt,a.monthly)=(o.id,o.asof_day,o.monthly)""")
    check(facts("select count(*),count(distinct(id,dt)),count(distinct id),countif(control0) from audit")==[[33202,33202,850,850]],'分母')
    check(facts("select count(*)-count(distinct(id,d,monthly)) from keys0")==[[0]],'观察键')
    return dict(shifted=facts("select countif(shifted) from audit"),files=facts('select count(*),sum(total) from ledger'),
       reach=facts("""select control0,count(*),countif(captured),countif(has_share),countif(has_share and has_unit),
          count(distinct id) filter(where has_share),countif(has_share and other_ids>0) from audit group by all order by 1"""),
       keys=facts("""select venue,count(*),countif(monthly),countif(in_panel),countif(in_prior),countif(other_ids>0)
        from keys0 group by all order by 1"""),
       gaps=facts("select sym0,dt,amt,unit_amt from special join gap using(id,sym0,dt) where has_share order by 1,2"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原件定位','ledger','dt'),('逐日报送','reported','dt,sym'),('全部边界','audit','id,dt'),('专项','special','id,dt'),('核查键','keys0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
