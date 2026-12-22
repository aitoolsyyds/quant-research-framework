"""Append newly verified daily lists to the fixed research evidence. No price or factor reads."""
import csv,gzip,hashlib,json,re,sys
from datetime import datetime,timezone
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo
from publication_priority import (BIND,OUT as QUEUE,scope,FINAL,REPORT,MANUAL,M,V,WORK,RULE,PLAN,guard,read,
    check,sha,pin,Path,connect,external_output_lock,save_new,POLICY as BASE)
from daily_indexes import check_file,path,receipt,quarter
from research_gp_packages import persist
SCRIPT=Path(__file__)
OUT=WORK/'V2.2日清单增量'/sha(SCRIPT)[:16]
BIND_HASH='24c68f6c0ea7dff066ad1a4d6e0734f04b932875dab8140e787989ffa43cd2b7'
POLICY=dict(BASE,目标='按新增清单实际命中的申报号重访全部依赖。归档修改时间及登记日期均不替代供应商交付。',
 判断规则='从172份已验基线追加新日清单，旧件、证据、版本变化即拒绝复用。重查同号所有行，按真实观察截止过滤，保留全档争议和截止前唯一两种状态。',
 输出='新增原文、引用和市场对应、月末及日频受影响观察、重复登载。未触及部分由原版引用，观察没有既往线索与未查到严格区分。',
 独立验收='从全部日清单的字节和完整观察集走独立全量重算路径，与增量双向比对。逐截止重登单验。',
 完成条件='前版前缀及未改键可追溯，每个新行号与状态可复核。无可用资格，无数值修改。')
TABLES=[('新增归档','added','edition'),('新增命中','added_rows','edition,pos'),('证券引用','ld','id,ref,adsh,anchor'),
        ('财报引用','fd','security_id,d,idx'),('月末变动','xd','security_id,d'),('观察变动','wd','id,d,monthly'),
        ('重登时点','repeated','scope0,sid,d,monthly,locator,adsh,anchor')]
def prepare(db,key):
    check(re.fullmatch('[0-9a-f]{16}',key),'覆盖标识')
    src=QUEUE/('覆盖-'+key+'.json')
    cfg=scope(db)
    pins=cfg['source'].copy()
    pin(pins,SCRIPT,sha(SCRIPT));pin(pins,BIND,BIND_HASH);pin(pins,src,sha(src))
    log=read(src)
    check(cfg==read(BIND) and hashlib.sha256(json.dumps(log,sort_keys=True).encode()).hexdigest()[:16]==key
      and log['binding']==BIND_HASH and set(log['days'])==set(cfg['queue'])
      and all(log[k]==cfg[k] for k in ('version','snapshot','manual','plan','eligible','applied')),'范围')
    prev=read(Path(read(FINAL)['log']))
    for k,h in prev['files'].items():check(log['files'].get(k)==h,'基线变动')
    for k,h in log['files'].items():
        check(check_file(k)==h,'归档内容')
        pin(pins,receipt(k),h);pin(pins,path(k),read(receipt(k))['sha256'])
    new={}
    for day,(state,name) in log['days'].items():
        if prev['days'].get(day,[None])[0]=='ARCHIVED':
            check([state,name]==prev['days'][day],'日期漂移')
        elif state=='ARCHIVED':
            check(name in log['files'] and name in [quarter(day)+'/master.'+day.replace('-','')+'.idx'+s for s in ('','.gz')],'归档路径')
            new[day]=name
    check(len(new)+172==log['stats']['dates']['ARCHIVED'],'增量')
    return log,new,pins
def parse(db,new):
    q=db.execute
    for name,src in [('added','i'),('added_rows','e')]:
        q(f'create temp table {name} as select * from {src} limit 0')
    targets={a for a, in q("select adsh from req union select adsh from s").fetchall()}
    for d,k in sorted(new.items()):
        r=read(receipt(k))
        at=datetime.strptime(r['modified'],'%a, %d %b %Y %H:%M:%S GMT').replace(tzinfo=timezone.utc)
        check(at<=datetime.fromisoformat(r['at']),'文件时间顺序')
        day=at.astimezone(ZoneInfo('America/New_York')).date().isoformat()
        hits=[]
        with (gzip.open if k.endswith('.gz') else open)(path(k),'rt',encoding='latin1',newline='\n') as fin:
            check('Daily Index of EDGAR Dissemination Feed' in next(fin),'文件标题')
            check(datetime.strptime(next(fin).split(':',1)[1].strip(),'%b %d, %Y').date().isoformat()==d,'文件日期')
            line=next(i for i,s in enumerate(fin,3) if s.startswith('CIK|Company Name|'))
            check(next(fin).strip().startswith('---'),'正文')
            n=0
            for pos,row in enumerate(csv.reader(fin,delimiter='|',quoting=csv.QUOTE_NONE),line+2):
                if not row:continue
                c,_,form,fd,link=row
                n+=1
                acc=link.rsplit('/',1)[-1][:-4]
                if acc not in targets:continue
                owner=link.split('/')[-2]
                check(c.isdigit() and owner.isdigit() and link==f'edgar/data/{owner}/{acc}.txt','证券及路径')
                hits.append((d,pos,c.zfill(10),form,fd,acc,owner.zfill(10)))
        q("insert into added values (?,?,?,?,?)",[d,k,at,day==d,n])
        if hits:q("insert into added_rows select "+','.join(['unnest(?)']*7),[list(t) for t in zip(*hits)])
def delta(q):
    q("""create temp table changed as select distinct adsh from added_rows""")
    q("""create temp table joint as with pages as (select * from added_rows union all select * from e semi join changed using(adsh)),
           editions as (select * from added union all select * from i)
           select p.*,c.modified,c.original_day,count(*) over(partition by adsh) reps from pages p join editions c using(edition)""")
    q("""create temp table keyed as select company,form,filed,adsh,min(edition) edition,min(pos) pos,
          min(modified) modified,max(reps) occurrences,bool_and(original_day) same_day
          from joint where company=owner0 group by all""")
    for table,c,fd,clock in [('f','cik',"replace(t.filed,'-','')",'receipt'),('l','company','t.filed','stamp0')]:
        extra=",state0,eligible" if table=='f' else ''
        out=table+'d'
        verdict="""state0,case when not strict_key then 'IDENTITY_REVIEW' when state0!='DATED_VERSION' then state0
           when cutoff>=modified then 'VERSION_BY_CUTOFF' else 'AFTER_CUTOFF' end finding,false eligible""" if table=='f' else 'state0 as finding'
        q(f"""create temp table {out} as with z as (
          select t.* exclude(edition,pos,modified,occurrences,finding,old_state{extra}),t.finding old_state,
          k.edition,k.pos,k.modified,k.occurrences,
          case when k.adsh is null then 'KEY_CONFLICT' when k.occurrences<>1 then 'MULTIPLE'
          when not k.same_day then 'OTHER_VINTAGE' when t.{clock} is null then 'NO_RECEIPT'
          when t.{clock}>k.modified then 'BEFORE_RECEIPT' else 'DATED_VERSION' end state0
          from {table} t join changed using(adsh)
          left join keyed k on t.adsh=k.adsh and t.{c}=k.company and t.form=k.form and {fd}=k.filed)
          select * exclude(state0),{verdict} from z""")
    q("""create temp table affected as select distinct id,ref from ld""")
    q("""create temp table uses0 as select id,ref,adsh,anchor,finding,modified,dt,edition from ld
        union all select id,ref,adsh,anchor,finding,modified,dt,edition from l semi join affected using(id,ref) anti join changed using(adsh)""")
    q("""create temp table wd as with tall as (select id,ref,count(*) links,countif(finding='DATED_VERSION') exact_links,
           max(modified) filter(finding='DATED_VERSION') latest0,countif(finding='OTHER_VINTAGE') revision_count,
           countif(edition<>dt) changed_day from uses0 group by all)
         select a.id,a.d,a.monthly,a.asof_day,a.outside0,a.ref,a.kind,a.rel,c.cutoff_utc::timestamptz cutoff,
            t.* exclude(id,ref),coalesce(w.finding,'PENDING') old_state,
            case when t.links<>t.exact_links then 'PENDING' when t.latest0<=c.cutoff_utc::timestamptz then 'VERSION_BY_CUTOFF'
            else 'AFTER_CUTOFF' end finding,false eligible
         from a0 a join tall t using(id,ref) join clock0 c using(d,monthly,asof_day) left join w using(id,d,monthly)""")
    q("""create temp table xd as with affected0 as (select distinct security_id,d from fd), uses1 as (
        select security_id,d,finding from fd union all select security_id,d,finding from f semi join affected0 using(security_id,d)
        anti join changed using(adsh)), sums as (select security_id,d,count(*) n,countif(finding='VERSION_BY_CUTOFF') complete0
        from uses1 group by all)
        select a.security_id,a.d,x.amount_state,x.indexed_all old_all,a.n,a.complete0,a.n=a.complete0 indexed_all,false eligible
        from sums a join x using(security_id,d)""")
    q("""create temp table repeated as with cases as (
        select 'market' scope0,t.id::varchar sid,t.d,t.monthly,t.ref::bigint locator,u.adsh,u.anchor,u.company,u.form,
            u.filed,u.stamp0,t.cutoff from wd t join ld u using(id,ref) where u.finding='MULTIPLE'
        union all select 'fiscal',security_id,d,true,idx,adsh,null,cik,form,replace(filed,'-',''),receipt,cutoff
            from fd where finding='MULTIPLE')
        select r.*,count(*) filter(j.modified<=r.cutoff) seen,count(*) filter(j.modified>r.cutoff) later,
          count(*) filter(j.modified<=r.cutoff)=1 and count(*) filter(j.original_day and j.modified between r.stamp0 and r.cutoff and
             j.company=r.company and j.owner0=r.company and j.form=r.form and j.filed=r.filed)=1 preserved,
          false eligible from cases r join joint j using(adsh) group by all""")
def stats(q):
    result={}
    for label,sql in [
        ('archive','select original_day,count(*),sum(n) from added group by all order by 1'),
        ('targets','select count(*),count(distinct adsh),count(distinct (edition,pos)) from added_rows'),
        ('market','select outside0,old_state,finding,count(*) from wd group by all order by 1,2,3'),
        ('legs','select old_state,finding,count(*) from ld group by all order by 1,2'),
        ('claims','select old_state,finding,count(*) from fd group by all order by 1,2'),
        ('months','select old_all,indexed_all,count(*),countif(amount_state=\'DIRECT_AMOUNTS\') from xd group by all order by 1,2'),
        ('repeat','select scope0,preserved,count(*),countif(later>0) from repeated group by all order by 1,2')]:
        result[label]=[list(r) for r in q(sql).fetchall()]
    return result
def run(key):
    guard(OUT,5<<30)
    base=OUT/key
    check(re.fullmatch('[0-9a-f]{16}',key),'清单名')
    base.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=base) as tmp:
        db.execute("set timezone='UTC'")
        log,new,pins=prepare(db,key)
        parse(db,new);delta(db.execute)
        files=persist(db,Path(tmp),TABLES)
        for k,h in files.items():
            p=base/k
            if not p.exists():(Path(tmp)/k).rename(p)
            check(sha(p)==h,'回读')
        summary=stats(db.execute)
        check(all(sha(Path(p))==h for p,h in pins.items()),'来源变化')
        p=base/'增量核对.json'
        print(p,save_new(p,dict(source=pins,version=RULE,plan=sha(PLAN),snapshot=V,manual=sha(MANUAL),stats=summary,
              coverage=log['stats'],policy=POLICY,files=files,eligible=False,applied=False)),summary)
if __name__=='__main__':
    with external_output_lock(M/'披露跨日验收.lock'):run(sys.argv[1])
