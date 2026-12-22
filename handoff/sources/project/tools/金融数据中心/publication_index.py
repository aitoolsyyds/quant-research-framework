"""Reconcile original SEC daily listing evidence with both research clocks, without changing release state."""
import csv,gzip,io,re
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from email.utils import parsedate_to_datetime
from tempfile import TemporaryDirectory
from publication_days import (OUT as DAYS,BIND,scope,check_file,path,receipt,quarter,MANUAL,WORK,M,PLAN,RULE,V,
         guard,read,sha,check,save_new,external_output_lock,connect,Path,POLICY as PRIOR)
from venue_history_lookup import ANCHOR,VCHECK,VTIME,PINS
from research_delivery import REPORT as TIME
from research_gp_packages import persist
SCRIPT=Path(__file__)
MASTER=DAYS/'覆盖-6e8a9e3b6d632346.json'
DIGEST='2ec87addf053ee1248d6ad6c3f3af38cdb49dfb94b541236adaff19c270860a1'
OUT=WORK/'V2.2可见范围与日索引'/sha(SCRIPT)[:16]/DIGEST[:12]
REPORT=OUT/'历史索引联查.json'
EAST=ZoneInfo('America/New_York')
POLICY=dict(PRIOR,目标='同一批每日清单验证财报和证券场所证据，隔离受理后但官方日索引版本尚晚于截止的情况。',
 范围='全部日月组合观察及池外未知、全部月末毛利来源。额外日期仅查既有清单，缺日期保留。',
 输入='受理与观察轴、报告匹配键、同日市场登记锚点、历史每日索引、HTTP 版本和受理回执。',
 判断规则='主体与档案路径、表单、登记日、申报号必须同时匹配。同日 HTTP 修改时间不晚于截止仅为归档版本线索，跨日修改单列。历史时钟、登记和首次可得不互代。无时区目录字段原文保留。',
 输出='逐日目录和日期、逐件原始行、毛利引用、观察全依赖汇总、交易所锚点到决策日的命中与未命中。各分母不得相加。',
 修复方法='目录或源文件缺失按优先队列补取。同源归档有冲突查原件。首批资格不推定。',
 完成条件='对照行可回查且全分母逐项分类可复核。不核实真实时钟，不放行交易日、财报或股票池。')
def pin(pins,p,h):
    check(sha(p)==h==pins.setdefault(str(p),h),'来源 '+str(p))
    return str(p)
def prepare(db):
    cfg=scope(db);pins=cfg['source'].copy()
    pin(pins,SCRIPT,sha(SCRIPT));pin(pins,MASTER,DIGEST)
    log=read(MASTER)
    pin(pins,BIND,log['binding'])
    check(read(BIND)==cfg and set(log['days'])==set(cfg['queue']),'任务')
    for key,h in log['files'].items():
        check(check_file(key)==h,'原件索引')
        pin(pins,receipt(key),h);pin(pins,path(key),read(receipt(key))['sha256'])
    for t,p,k in [('s',ANCHOR,'申报交易线索'),('a0',ANCHOR,'观察定位'),('r',VCHECK,'相邻受理'),
                  ('ts',VTIME,'全部申报时钟'),('clock0',TIME,'交易时钟')]:
        pin(pins,p,PINS.get(p,'efd88b4e3bd883304bcb870aad0abe4b5a6e0540c0034a214a876e20ce906708'))
        f=p.parent/(k+'.parquet')
        db.read_parquet(pin(pins,f,read(p)['files'][f.name])).create_view(t)
    return pins
def create(db,t,names,rows):
    db.execute('create temp table '+t+' as select '+','.join('unnest(?) as '+n for n in names.split()),[list(c) for c in zip(*rows,strict=True)])
def parse(db):
    dates=[];rows=[]
    q=db.execute
    targets={x[0] for x in q('select adsh from req where adsh is not null union select adsh from s').fetchall()}
    for d,(state,f) in sorted(read(MASTER)['days'].items()):
        if state!='ARCHIVED':dates.append((d,state,f,None,None,None,0));continue
        raw=path(f).read_bytes()
        if f.endswith('.gz'):raw=gzip.decompress(raw)
        plain=raw.decode('latin1').split('\n')
        dt=datetime.strptime(plain[1].split(':',1)[1].strip(),'%b %d, %Y').date().isoformat()
        head=next(i for i,x in enumerate(plain) if x.strip()=='CIK|Company Name|Form Type|Date Filed|File Name')
        check(dt==d and '-' in plain[head+1] and 'Daily Index of EDGAR Dissemination Feed' in plain[0],'日期')
        meta=read(receipt(f))
        modified=parsedate_to_datetime(meta['modified'])
        check(modified.tzinfo and modified<=datetime.fromisoformat(meta['at']),'来源时区')
        stamp=modified.astimezone(EAST)
        info,=[r for r in read(path(quarter(d)+'/index.json'))['directory']['item'] if r['name']==path(f).name]
        n=0
        for i,line in enumerate(plain[head+2:],head+3):
            if not line.strip():continue
            n+=1
            cik,_,form,fd,location=line.rstrip('\r').split('|')
            m=re.fullmatch(r'edgar/data/(\d+)/(\d{10}-\d{2}-\d{6})\.txt',location)
            check(m and cik.isdigit() and len(fd)==8,'索引行')
            if m[2] in targets:rows.append((d,i,cik.zfill(10),form,fd,m[2],m[1].zfill(10)))
        dates.append((d,state,f,info['last-modified'],modified.astimezone(timezone.utc).isoformat(),stamp.date().isoformat()==d,n))
    create(db,'dates','dt state0 file0 catalog_stamp modified same_day0 lines0',dates)
    create(db,'items','dt pos company form filed adsh owner0',rows)
    q("""create temp table listed as select dt,company,form,adsh, count(*) n,
          countif(owner0=company and filed=replace(dt,'-','')) exact_n,
          min(pos) filter(owner0=company and filed=replace(dt,'-','')) pos from items group by all""")
    q('create temp table seen as select dt,adsh,count(*) total from items group by all')
def fiscal(db):
    q=db.execute
    q("""create temp table claims as with a0 as (select x.security_id,x.d,x.idx,x.adsh,x.filed,x.form,x.cik,x.strict_key,
        x.cutoff,x.amount_state,d.state0,d.modified,d.same_day0,m.n,m.exact_n,m.pos,r.total,
        case when x.adsh is null then 'NO_LINK' when not x.strict_key then 'REVIEW_IDENTITY'
        when d.state0 is distinct from 'ARCHIVED' then 'NO_ARCHIVE'
        when r.total is null then 'ABSENT_IN_DAY' when m.n is null or m.exact_n=0 then 'DIFFERENT_FILING'
        when m.n>1 or r.total>1 then 'MULTIPLE' when not d.same_day0 then 'OTHER_VINTAGE'
        when d.modified::timestamptz>x.cutoff then 'AFTER_CUTOFF' else 'VERSION_BY_CUTOFF' end finding
        from req x left join dates d on d.dt=x.filed
        left join seen r on r.dt=x.filed and r.adsh=x.adsh
        left join listed m on m.dt=x.filed and m.adsh=x.adsh and m.company=x.cik and m.form=x.form)
        select *,false eligible from a0""")
    q("""create temp table month0 as with c as (select security_id,d,count(*) refs,
        countif(finding='VERSION_BY_CUTOFF') early_n,countif(finding='OTHER_VINTAGE') revised_n,
        countif(finding='NO_ARCHIVE') absent_n,countif(finding='AFTER_CUTOFF') later_n
        from claims group by 1,2)
        select o.security_id,o.d,o.amount_state,o.phase,o.reason,o.cutoff,c.refs,c.early_n,c.revised_n,c.absent_n,c.later_n,
          coalesce(c.refs>0 and c.early_n=c.refs,false) indexed_all,false eligible from o left join c using(security_id,d)""")
    check(q("select count(*),count(distinct(security_id,d,idx)),countif(eligible) from claims").fetchall()==[(660964,660964,0)],'财报引用')
    check(q("""select count(*),count(distinct(security_id,d)),count(refs),sum(refs),
        countif((phase='FINITE')!=(refs is not null)) from month0""").fetchall()==[(346942,346942,210700,660964,0)],'月度分母')
def market(db):
    q=db.execute
    q("""create temp table mapping as
       select s.id,r.ref,s.dt,s.adsh,s.anchor,s.company,t.form,s.sym,s.type0,s.stamp0,d.state0,d.modified,d.same_day0,l.pos,
              l.n,l.exact_n,x.total,
           case when d.state0 is distinct from 'ARCHIVED' then 'NO_ARCHIVE'
            when x.total is null then 'ABSENT_IN_DAY' when l.n is null or l.exact_n=0 then 'DIFFERENT_FILING'
            when x.total>1 or l.n>1 then 'MULTIPLE' when not d.same_day0 then 'OTHER_VINTAGE'
            when d.modified::timestamptz<s.stamp0 then 'BEFORE_ACCEPTANCE' else 'DATED_VERSION' end finding
       from s join r on s.id=r.id and s.lo0=r.lo0 and s.stamp0=r.stamp0
       join ts t on t.company=s.company and t.adsh=s.adsh and t.day0=s.dt::date
       left join dates d on d.dt=s.dt left join seen x on x.dt=s.dt and x.adsh=s.adsh
       left join listed l on l.dt=s.dt and l.adsh=s.adsh and l.form=t.form and l.company=s.company
       where s.timing='MATCH'""")
    q("""create temp table anchors as select id,ref,count(*) links,
       countif(finding='DATED_VERSION') exact_links,max(modified::timestamptz) filter(finding='DATED_VERSION') latest0,
       countif(finding='OTHER_VINTAGE') revision_count from mapping group by 1,2""")
    check(q('select count(*) from r anti join anchors using(id,ref)').fetchall()==[(0,)],'无对应锚点')
    q("""create temp table scope0 as select a.id,a.d,a.monthly,a.asof_day,a.outside0,a.ref,a.kind,
          a.rel,c.cutoff_utc::timestamptz cutoff,x.links,x.exact_links,x.latest0,x.revision_count,
          case when a.ref is null then 'NO_PRIOR' when x.links is null then error('missing ref')
          when x.exact_links<x.links then 'PENDING' when x.latest0>c.cutoff_utc::timestamptz then 'AFTER_CUTOFF'
          else 'VERSION_BY_CUTOFF' end finding,false eligible
       from a0 a join clock0 c using(d,monthly,asof_day) left join anchors x using(id,ref)""")
    check(q("""select count(*),count(distinct(id,d,monthly)),count(ref),countif(outside0),countif(eligible)
          from scope0""").fetchall()==[(8823530,8823530,4667003,1210841,0)],'证券时钟分母')
    q("create temp table matches0 as select * from scope0 where exact_links>0 or revision_count>0")
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        q=db.execute
        q("set timezone='UTC'")
        pins=prepare(db);parse(db);fiscal(db);market(db)
        stats={}
        for key,sql in [('dates','select state0,same_day0,count(*),sum(lines0) from dates group by all order by 1,2'),
            ('claims','select finding,count(*) from claims group by 1 order by 1'),
            ('month','select amount_state,count(*) from month0 where indexed_all group by 1 order by 1'),
            ('venues','select outside0,finding,count(*),countif(kind=\'NASDAQ_COMMON_HINT\') from scope0 group by 1,2 order by 1,2'),
            ('anchors','select finding,count(*) from mapping group by 1 order by 1')]:
            stats[key]=[list(r) for r in q(sql).fetchall()]
        out=persist(db,Path(tmp),[('日期','dates','dt'),('索引行','items','dt,pos'),('引用','claims','security_id,d,idx'),
            ('月末','month0','security_id,d'),('登记','mapping','id,ref,adsh,anchor'),('观察命中','matches0','id,monthly,d')])
        for k,h in out.items():
            p=OUT/k
            if not p.exists():(Path(tmp)/k).rename(p)
            check(sha(p)==h,'文件回读')
        check(all(sha(Path(k))==h for k,h in pins.items()),'输入不变')
        print(REPORT,save_new(REPORT,dict(source=pins,version=RULE,plan=sha(PLAN),snapshot=V,manual=sha(MANUAL),files=out,
           stats=stats,policy=POLICY,eligible=False,applied=False)),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'历史日索引联验.lock'):run()
