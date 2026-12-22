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
from sec_unit_batch import receipt,result,NAMES
from research_separation_axis import sources,CAL,csv,gzip
from research_panel import FILES,RESULT
from research_exchange_reverse import REPORT as EXT
from research_usage_coverage import REPORT as COV
from research_quality import COVERAGE
from sec_label_union import FIX
from collections import defaultdict
from form13_times import verify_package
REV=receipt(NAMES)
RH='808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910'
from venue_acceptance import REPORT as VTIME
VH='994e0513702d4081e93555cdc6e0a4c0dd253d52f4cf5e72933634bbaba3109c'
from venue_acceptance_check import REPORT as REVIEW
AUDIT='bf4986a2458e21e1e0285cc159f188c12af31006915686b5798e48ede77bc737'
from venue_anchor_history import REPORT as ANCHOR,bind
ANCHOR_HASH='66500200d527a59be1da3e8f319845635eebaf8ccafb97e839ee3ce276f497b5'
from research_venue import extract,venue
DEST=OUT/'交易场所区间复核'
REPORT=DEST/'时段与末次转场.json'
POLICY=dict(BASE,目标='独立复验实际判定时点的最近一次申报。区分后续转至场外与当日市场矛盾，防止用未来转场判断此前挂牌。',
 范围='全部入池及池外待核、两版证券主档及市场变更。申报和一组证券日观察之间为多对多。',
 输入='SEC登记位置、双版原始股票主档与转场、判定时钟、资格和历史区间、市场交集。',
 业务边界='只作身份与市场核验；事后转板不提供先前交易资格，申报时刻不证明可交易。原规则和疑点均保留。',
 判断规则='对每份登记定位按有效日的转入转出。两版当日均为 Nasdaq、原件支持普通股、同段同号、最后转OTC且已在最后报价之后才单列末端差异。其余不改。',
 容差='时间严格早于截止，同证券同区间。先后次序以实际日期而非文件顺序为准。截止前仅保留最新位置，同秒混合按异常。',
 输出='两次转场原行与末端差异、逐件交叉、日月分母及差异；历史区间无证据、旧池外、当日盘后分别列出。',
 核验依据='双版原始CSV、分段左闭右开、按时间排序的相邻受理位置以及原始日月键。',
 独立验收='区间算法替代向前匹配，逐键证明首条及后继边界。按独立来源分离名单和交易所。')
def init(db):
    pins=bind(db)
    sources(db,pins,[(ANCHOR,ANCHOR_HASH,[('申报交易线索','sig'),('受理位置','pt'),('观察定位','a')])])
    old,oa=extract('base',pins);new,na=extract('snapshot',pins)
    check(all(sha(Path(x))==h for x,h in pins.items() if x.endswith('.zip')),'归档')
    db.execute('create temp table changes(id int,d0 varchar,before0 varchar,after0 varchar,start_line int,end_line int,master_line int,last_px varchar,final_venue varchar)')
    rows=[]
    for sid,events in na.items():
        byday=defaultdict(dict)
        for d,k,ex,line in events:
            check(k not in byday[d],'重复转场');byday[d][k]=(ex,line)
        for d in sorted(byday):
            p=byday[d];start=p.get('exchangefrom',(None,None));end=p.get('exchangeto',(None,None))
            rows.append((sid,d,start[0],end[0],start[1],end[1],new[sid][-1],new[sid][3],new[sid][1]))
    db.executemany('insert into changes values (?,?,?,?,?,?,?,?,?)',rows)
    db.execute('create temp table replay(id int,dt varchar,earlier varchar,later varchar)')
    with TemporaryDirectory(dir=OUT) as tmp:
        path=Path(tmp)/'venue.csv'
        with path.open('w',newline='') as f:
            w=csv.writer(f)
            for i,d in db.execute("select distinct id,dt from sig").fetchall():
                w.writerow([i,d,venue(old.get(i),oa[i],d),venue(new[i],na[i],d)])
        db.execute("insert into replay select * from read_csv(?,delim=',',header=false,all_varchar=true)",[str(path)])
    return pins
def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    def empty(s):check(not q(s+' limit 1').fetchall(),s[:85])
    empty("select * from sig join replay using(id,dt) where earlier is distinct from market_a or later is distinct from market_b")
    q("""create temp table last0 as from changes qualify row_number() over(partition by id order by d0 desc)=1""")
    q("""create temp table tails as select s.id,s.dt,s.sym,s.adsh,s.anchor,s.lo0,s.hi0,s.stamp0,s.timing,s.type0,
       r.earlier,r.later,s.mkt,c.* exclude(id),case
       when c.d0>s.dt and c.d0>c.last_px and c.d0>=s.hi0 and c.before0='NASDAQ' and c.after0='OTC'
       and c.final_venue='NASDAQ' and s.issue='' and s.mkt='NASDAQ' and r.earlier='NASDAQ' and r.later='NASDAQ'
       and s.kind0='COMMON_HINT' and s.venue0='NASDAQ' then 'LATER_OTC'
       when c.d0>s.dt then 'FUTURE_OTHER' else 'PRIOR_OR_SAME' end diff0,false eligible
       from sig s join replay r using(id,dt) left join last0 c using(id) where s.inconsistent""")
    empty("select * from tails where d0 is null or final_venue=after0 or eligible")
    q("""create temp table ranks as with c0 as (
       select s.id,s.lo0,s.stamp0,count(*) n,countif(t.diff0='LATER_OTC') raised,
       countif(t.diff0='LATER_OTC' or s.type0='NASDAQ_COMMON_HINT') agreed,
       count(distinct s.type0) types,min(s.type0) first_kind
       from sig s left join tails t using(adsh,anchor) where s.stamp0 is not null group by 1,2,3)
       select p.*,c.n,c.raised,c.agreed,c.types,c.first_kind,
        lead(p.stamp0) over(partition by p.id,p.lo0 order by p.stamp0) until0
       from pt p full join c0 c using(id,lo0,stamp0)""")
    empty("""select * from ranks where n is null or ref is null or n<>filings or kind<>if(types=1,first_kind,'MIXED')""")
    q("""create temp table first0 as select id,lo0,min(stamp0) first_stamp from pt group by 1,2""")
    q("""create temp table direct as select id,dt,count(*) filter(where stamp0<cutoff) n,
        countif(stamp0<cutoff and (diff0='LATER_OTC' or type0='NASDAQ_COMMON_HINT')) agree_now,
        countif(stamp0<cutoff and diff0='LATER_OTC') delayed
        from (select s.id,s.dt,s.stamp0,s.cutoff,s.type0,t.diff0 from sig s left join tails t using(adsh,anchor))
        group by 1,2""")
    q("""create temp table proof as select ref,id,lo0,dt,stamp0,until0,kind,raised,
        raised>0 and agreed=n tail_only from ranks""")
    q("""create temp table years(y varchar,outside0 bool,monthly bool,n bigint,missing bigint,bad bigint,no_contact bigint,
       aligned bigint,delayed bigint,delayed_clear bigint,unrelated bigint,eligible bool)""")
    for y in range(2015,2026):
        q(f"""insert into years with independent as (
          select id,d,monthly,asof_day,false ext0,cutoff_utc::timestamptz cut from base where left(d,4)='{y}'
          union all select id,d,monthly,asof_day,true,cut from extra join cal using(d,monthly,asof_day) where left(d,4)='{y}'),
         panel as (select r.*,p.lo0 from independent r left join pi p on p.id=r.id and r.asof_day>=p.lo0 and r.asof_day<p.hi0),
         cmp as (select b.*,a.rel,a.ref,a.kind,a.early_n,a.other_n,a.disputed,a.urgent,a.adjustment,
            f.first_stamp,r.stamp0,r.until0,r.kind expected,r.dt,r.raised,r.tail_only,c.n cn,c.agree_now,c.delayed,
            a.id is null or b.id is null or a.outside0 is distinct from b.ext0 or a.asof_day is distinct from b.asof_day missing0
         from panel b full join (select * from a where left(d,4)='{y}') a using(id,d,monthly)
         left join first0 f on b.id=f.id and b.lo0=f.lo0
         left join proof r on r.ref=a.ref and r.lo0=b.lo0 and r.id=b.id
         left join direct c on c.id=b.id and c.dt=b.asof_day)
         select '{y}',ext0,monthly,count(*),countif(missing0),countif(
           (ref is null)<>(first_stamp is null or first_stamp>=cut)
           or (ref is not null and (stamp0 is null or stamp0>=cut or until0<cut))
           or kind is distinct from expected or early_n<>coalesce(cn,0)
           or rel<>case when lo0 is null then 'NO_INTERVAL' when ref is null then 'NO_PRIOR'
             when dt=asof_day then 'SAME_SESSION' else 'EARLIER_ONLY' end),
         countif(ref is null),countif(cn>0 and agree_now=cn),countif(cn>0 and agree_now=cn and delayed>0),
         countif(cn>0 and agree_now=cn and delayed>0 and not urgent and not adjustment and disputed=0),
         countif(tail_only and dt<asof_day),false from cmp group by 1,2,3""")
        empty('select * from years where bad>0 or missing>0')
    check(facts('select sum(n)::bigint from years')==[[8823530]],'完整性')
    return dict(market=facts("select diff0,count(*),count(distinct id),countif(timing='MATCH') from tails group by 1 order by 1"),
      milestones=facts("""select outside0,monthly,sum(n)::bigint,sum(no_contact)::bigint,sum(aligned)::bigint,
       sum(delayed)::bigint,sum(delayed_clear)::bigint,sum(unrelated)::bigint from years group by 1,2 order by 1,2"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("分年核查","years","y,outside0,monthly"),("原转场","changes","id,d0"),("末段异议","tails","id,dt,adsh,anchor"),("相邻受理","proof","ref")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'证券时段查证.lock'):run()
