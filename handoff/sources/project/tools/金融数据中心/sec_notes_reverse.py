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

from sec_notes_partition import report
from sec_notes_link import result
from research_same_day import inputs
from research_venue import extract,venue
from collections import Counter,defaultdict
from key_clock_alignment import OUT as MATRIX,numeric
import struct,sys,csv
POLICY=dict(BASE,目标='自全部披露反查交易所、主体及类别，与首批历史名单正反向核对，包括没有出现在原名单的证券。',
 输入='冻结附注包的原件、申报与证券明细，历史代码（含已验更正），两版主档、原始转板两侧、全证券日频资格矩阵和首批实际观察。',
 范围='所选分区全部申报及每个证券上下文。按实际受理日对照，不推断其它日期。保留无证券标签、多重主体和未覆盖证券。按年复核命中历史交易日的整份矩阵索引。',
 判断规则='主体和有效期内逐字代码须相符。顺推转板链并独立用反向查找。优先检查两版均与交易所披露不符、疑似普通股被排除及所选类别冲突，保留无交易时点。',
 输出='申报、上下文、证券候选、历史资格原因和待查清单。优先级仅供追查。不得混用日频观察日与决策日。',
 业务边界='所有结果是线索。披露日、上市生效日、可交易日和真实可用日分开。证券类别来自标题筛查，不用于认定资格。历史代码和主体冲突不能自动转给新公司。',
 独立验收='以原始行动按顺序重演，与按日期找最近转板的 SQL 对照。SEC登记与首批旧日键逐一反查，按证券和时间对照冻结全量矩阵及此前同日关联。')
def receipt(names):
    import hashlib
    return OUT/hashlib.sha256('|'.join(sorted(names)).encode()).hexdigest()[:16]/'全部披露反向核对.json'
def init(db,names):
    check(names and len(names)==len(set(names)),'批次')
    pins=inputs(db)
    for view,k,fn in [('sub0','申报',report),('ctx','证券上下文',report),('prior0','同日关联',result)]:
        parts=[]
        for name in sorted(names):
            r=fn(name);d=read(r);f=r.parent/(k+'.parquet')
            check(d['partition']==name and d['snapshot']==V and d['version']==RULE and
              d['program']==sha(Path(sys.modules[fn.__module__].__file__)) and not d['eligible'],'前件绑定')
            if fn==result:check(d['source'][str(report(name))]==sha(report(name)),'归档')
            for key,h in d['source'].items():
                if key not in pins:check(sha(Path(key))==h,'输入变动')
                check(pins.get(key,h)==h,'输入版本')
                pins[key]=h
            check(sha(f)==d['files'][f.name],'数据文件')
            pins[str(r)]=sha(r);pins[str(f)]=sha(f)
            parts.append(str(f))
        db.read_parquet(parts).create_view(view)
    return pins
def map_ids(db):
    q=db.execute
    check(not q('select 1 from sub0 group by adsh having count(*)<>1 limit 1').fetchall(),'申报交叉重复')
    q("""create temp table obs as select s.adsh,s.company,s.form,s.accepted::date day0,s.filed,s.cik_status,
          c.refs[1] anchor,c.refs,c.status0,c.sym0,c.title0,c.venue0,c.context,c.ddate,c.n_sym,c.variants,
          case when c.status0<>'TRIPLE' or c.status0 is null then 'UNKNOWN'
            when regexp_matches(lower(c.title0),'warrant|preferred|rights|debenture|notes|bonds|depositary|units?|beneficial|trust|convertible|etf|fund') then 'COMPLEX'
            when regexp_matches(lower(c.title0),'common (stock|shares?)|ordinary shares?|shares? of common') then 'COMMON_HINT'
            else 'OTHER' end kind0 from sub0 s left join ctx c using(adsh)""")
    q("""create temp table candidates as select o.*,i.id,i.lo,i.hi,m.ticker,m.cik,m.categories,m.venue final0,
       count(i.id) over(partition by adsh,anchor) n_map,case
          when anchor is null then 'NO_SECURITY_TAG'
          when status0<>'TRIPLE' then status0
          when n_map>1 then 'MULTIPLE'
          when i.id is null then 'NO_EXACT_SYMBOL'
          when m.ticker is null then 'OUTSIDE_STOCK_MASTER'
          when m.cik is null or cik_status<>'AGREE' or m.issuers<>1 then 'UNKNOWN_ISSUER'
          when company<>m.cik then 'ISSUER_MISMATCH' else 'MATCH' end id_state
        from obs o left join intervals i on o.n_sym=1 and not o.variants and i.sym=o.sym0 and
            i.lo::date<=o.day0 and i.hi::date>o.day0 left join master m on m.permaticker=i.id::varchar and m.price_role='stocks'""")
    check(not q("select 1 from candidates group by adsh,anchor,id having count(*)>1 limit 1").fetchall(),'重复代码区间')
    # Retain both sides of each action. A broken chain cannot establish the listing market.
    q("""create temp table transfers as with pairs as
       (select ticker,date::date day1,countif(action='exchangefrom') nf,countif(action='exchangeto') nt,
          max(contraname) filter(action='exchangefrom') src,max(contraname) filter(action='exchangeto') dst
          from acts where action in ('exchangefrom','exchangeto') group by 1,2),
       links as (select *,lag(dst) over(partition by ticker order by day1) prev from pairs)
       select *,bool_or(nf<>1 or nt<>1 or (prev is not null and prev<>src)) over(partition by ticker) broken,
          first_value(src) over(partition by ticker order by day1) first_exchange,
          last_value(dst) over(partition by ticker order by day1 rows between unbounded preceding and unbounded following) last_exchange
       from links""")
    q("""create temp table marked as with end0 as (select distinct ticker,broken,first_exchange,last_exchange from transfers),
       direct as (select a.*,b.day1,b.dst from candidates a asof left join transfers b on a.ticker=b.ticker and a.day0>=b.day1)
       select direct.*,case when broken then 'CONFLICT' else coalesce(dst,first_exchange,final0) end chain0,
          last_exchange is not null and last_exchange<>final0 inconsistent
       from direct left join end0 using(ticker)""")
def compare(db,pins,tmp):
    q=db.execute
    old,a=extract('base',pins);new,b=extract('snapshot',pins)
    check(all(sha(Path(f))==h for f,h in pins.items() if f.endswith('.zip')),'原包')
    targets=defaultdict(set)
    for sid,day,chain,ticker in q("select distinct id,day0::varchar,chain0,ticker from marked where ticker is not null").fetchall():
        src=new[sid]
        check(src[0]==ticker,'主档')
        right=venue(src,b[sid],day);left=venue(old.get(sid),a[sid],day)
        if right!='OUTSIDE':check(right==chain,'交易所链 '+str((sid,day,right,chain)))
        targets[day].add((sid,left,right))
    marks={}
    plan=MATRIX/'依据.json'
    check(sha(plan)=='2a610d54b3d0cbad97c7ef32c71d60fb01f55d2950a7e46687f735332945242c','矩阵')
    pins[str(plan)]=sha(plan)
    for y,files in read(plan)['matrix'].items():
        if not any(d[:4] in (y,str(int(y)+1)) for d in targets):continue
        for key in ('array','index'):
            item=files[key];p=Path(item['path'])
            check(sha(p)==item['sha256'],'轴');pins[str(p)]=item['sha256']
        ix=read(Path(files['index']['path']));n=len(ix['appointments']);w=len(old)
        keys=[(j,r['decision_session']) for j,r in enumerate(ix['appointments']) if r['decision_session'] in targets]
        if not keys:continue
        with ZipFile(files['array']['path']) as z:
            axis=struct.unpack('<'+str(w)+'q',numeric(z,'native','<i8',(w,),w*8))
            where={v:j for j,v in enumerate(axis)};check(set(where)==set(old),'全轴')
            reasons=numeric(z,'reason','|u1',(n,w),n*w)
            state=numeric(z,'state','|u1',(n,w),n*w)
        for j,day in keys:
            lookup={v:k for k,v in ix['reason_codes_by_decision_date'][day].items()}
            check(day not in marks,'时点重叠');marks[day]={}
            for sid,_,_ in targets[day]:
                if sid in where:
                    off=j*w+where[sid];reason=lookup[reasons[off]]
                    check((state[off]==1)==(reason=='ELIGIBLE_VENDOR_RECONSTRUCTION'),'原状态')
                    marks[day][sid]=(state[off],reason)
    f=tmp/'对照.csv'
    with f.open('x') as stream:
        w=csv.writer(stream);w.writerow(['id','day0','market_a','market_b','state0','reason0'])
        for day,items in targets.items():
            for sid,x,y in items:
                state,r=marks.get(day,{}).get(sid,(None,'NO_DECISION' if day not in marks else 'MISSING_AXIS'))
                w.writerow([sid,day,x,y,state,r])
    q("""create temp table mark as select id::integer id,day0::date day0,market_a,market_b,state0::integer state0,reason0
        from read_csv(?,all_varchar=true,header=true)""",[str(f)])
    f.unlink()
    q("""create temp table panel0 as select id,asof_day::date day0,bool_or(not monthly) daily0,bool_or(monthly) monthly0
        from panel where asof_day::date in (select distinct day0 from marked) group by 1,2""")
    check(not q("""select 1 from mark left join panel0 using(id,day0) where
          coalesce(state0=1,false)<>coalesce(daily0,false) limit 1""").fetchall(),'原日键与矩阵')
    q("""create temp table ledger as select a.*,m.market_a,m.market_b,m.state0,m.reason0,
        coalesce(p.daily0,false) in_day,coalesce(p.monthly0,false) in_month,
        case when id_state<>'MATCH' then id_state
          when inconsistent or market_b in ('CONFLICT','OUTSIDE') then 'CHAIN_REVIEW'
          when venue0='NONE' then 'NO_VENUE'
          when (venue0='NASDAQ')<>(market_b='NASDAQ') then 'MARKET_REVIEW'
          when market_b<>'NASDAQ' then 'OTHER_MARKET'
          when reason0='NO_DECISION' then 'NO_SESSION'
          when kind0='COMMON_HINT' and reason0='NOT_NASDAQ_AT_MONTH_END' then 'OLD_MARKET_REVIEW'
          when kind0='COMPLEX' and (in_day or in_month) then 'TITLE_REVIEW'
          when kind0<>'COMMON_HINT' then 'OTHER_TITLE'
          when in_day then 'ALIGNED_DAY'
          else 'NOT_IN_DAY' end finding,false eligible
        from marked a left join mark m using(id,day0) left join panel0 p using(id,day0)""")
    check(not q("""select 1 from ledger where ticker is not null and (market_b is null or reason0 is null) limit 1""").fetchall(),'分母')
    check(not q("""with x as (select adsh,anchor,id,in_day,in_month from ledger where id_state='MATCH' and (in_day or in_month)),
        y as (select adsh,refs[1] anchor,id,bool_or(not monthly) in_day,bool_or(monthly) in_month from prior0
          where evidence='JOINT_HINT' group by 1,2,3)
        select 1 from x full join y using(adsh,anchor,id,in_day,in_month) where x.id is null or y.id is null limit 1""").fetchall(),'同日两向差异')
    def data(sql):return [list(r) for r in q(sql).fetchall()]
    counts=data("""select count(*),count(distinct adsh),count(distinct (adsh,anchor)) filter(anchor is not null),
       countif(eligible),countif(id_state='MATCH'),countif(in_day),countif(in_month),countif(inconsistent) from ledger""")[0]
    check(counts[1:4]==[q('select count(*) from sub0').fetchall()[0][0],q('select count(*) from ctx').fetchall()[0][0],0],'全项')
    return dict(counts=counts,scope=data("""select finding,count(*),count(distinct id),countif(venue0='NASDAQ'),
       countif(in_day),countif(in_month) from ledger group by 1 order by 1"""),
       outside=data("""select reason0,count(*),count(distinct id) from ledger where finding='NOT_IN_DAY' group by 1 order by 1"""))
def run(names):
    dest=receipt(names);guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db,names);map_ids(db);stats=compare(db,pins,Path(tmp))
        files=persist(db,Path(tmp),[('反向全表','ledger','adsh,anchor,id'),('原资格','mark','id,day0')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           partitions=sorted(names),policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not dest.exists():
            save_new(Path(tmp)/dest.name,doc);Path(tmp).rename(dest.parent)
        check(read(dest)==doc and all(sha(dest.parent/k)==h for k,h in files.items()),'回读')
        print(dest,sha(dest),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'附注反向核对.lock'):run(sys.argv[1:])
