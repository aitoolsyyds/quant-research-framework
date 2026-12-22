"""Independent as-of audit of the first 172 SEC daily master lists. No release writes."""
import csv,gzip,re
from datetime import datetime,timezone
from collections import defaultdict
from zoneinfo import ZoneInfo
from publication_cross import (HOME,OLD,OLD_HASH,prepare,receipt,path,read,sha,guard,pin,connect,check,M,V,
    PLAN,RULE,MANUAL,WORK,Path,external_output_lock,persist,TemporaryDirectory,save_new,POLICY as PRIOR)
from fiscal_headers import location
SCRIPT=Path(__file__)
FINAL=HOME/'25dcc637a974689b/跨日映射.json'
DIGEST='34f9d89063e7682ab23db4826ee61484d3c5414622955d3e47221907ef94cd67'
REJECTED=HOME.parent/'bb11330c87c8aabc'/FINAL.parent.name/FINAL.name
BACKUP=M.parent/'06_版本与恢复/程序存档/env-7ff2ccc0a442e2270ba2e20dfe119216984d7c8dc8a419b17a3e489e57fc0ce3/tools/金融数据中心/publication_cross.py'
OUT=WORK/'V2.2每日索引独立回放'/sha(SCRIPT)[:16]
REPORT=OUT/'独立回放.json'
NY=ZoneInfo('America/New_York')
POLICY=dict(PRIOR,目标='独立重读日清单、重建观察分母并隔离后续重复登载。',
 判断规则='全档冲突留在复核层。单独按每个截止时刻过滤归档版本后再数申报号出现次数。以后重登不倒推消除此前归档证据，同一时点有歧义不自动选。时间相等仅表示版本不晚于截止。',
 输出='全量复算统计、原件时钟核对及重复申报逐截止版本对照。证据均不供训练直接读取。',
 完成条件='原件行号、键、归档日期、修改时刻、两套观察全集及差异均核对。无供应商到达证据不升级。')
def bind(db):
    pins=prepare(db)
    for p,h in [(FINAL,DIGEST),(SCRIPT,sha(SCRIPT)),(OLD,OLD_HASH)]:pin(pins,p,h)
    doc=read(FINAL)
    check(not doc['eligible'] and not doc['applied'] and doc['snapshot']==V and doc['version']==RULE and
          doc['manual']==sha(MANUAL) and doc['plan']==sha(PLAN),'版本')
    for p,h in doc['source'].items():pin(pins,Path(p),h)
    for t,k in [('w','观察位置'),('l','场所映射'),('f','实际引用'),('x','月末覆盖'),('e','原文位置'),('i','每日清单'),
                ('wo','观察命中'),('lo','登记'),('fo','引用'),('xo','月末')]:
        p=OLD if t.endswith('o') else FINAL
        f=p.parent/(k+'.parquet')
        db.read_parquet(pin(pins,f,read(p)['files'][f.name])).create_view(t)
    return pins
def original(q):
    targets={a for a, in q('select adsh from req union select adsh from s').fetchall()}
    rows=defaultdict(list)
    wanted={(d,pos):tuple(data) for d,pos,*data in q('select * from e').fetchall()}
    check(len(wanted)==40861,'行号')
    days=q('select * from i order by edition').fetchall()
    log=read(Path(read(FINAL)['log']))
    check({d:k for d,k,*_ in days}=={d:k for d,(s,k) in log['days'].items() if s=='ARCHIVED'},'索引全集')
    total=0
    for d,k,stamp,same,n in days:
        meta=read(receipt(k))
        at=datetime.strptime(meta['modified'],'%a, %d %b %Y %H:%M:%S GMT').replace(tzinfo=timezone.utc)
        check(stamp==at<=datetime.fromisoformat(meta['at']) and same==(d==at.astimezone(NY).date().isoformat()),'归档时钟')
        with (gzip.open if k.endswith('.gz') else open)(path(k),'rt',encoding='latin1',newline='\n') as fp:
            check('Daily Index of EDGAR Dissemination Feed' in next(fp),'标题')
            check(datetime.strptime(next(fp).split(':',1)[1].strip(),'%b %d, %Y').date().isoformat()==d,'日期')
            start=next(j for j,line in enumerate(fp,3) if line.startswith('CIK|Company Name|'))
            check(next(fp).startswith('---'),'分隔')
            count=0
            for pos,line in enumerate(csv.reader(fp,delimiter='|',quoting=csv.QUOTE_NONE),start+2):
                if not line:continue
                c,_,form,fd,link=line
                count+=1
                adsh=Path(link).stem
                if adsh not in targets:continue
                owner=Path(link).parent.name.zfill(10)
                key=(c.zfill(10),form,fd,adsh,owner)
                check(key==wanted.pop((d,pos),None),'原文行')
                rows[adsh].append((key,d,pos,at,same))
            check(count==n,'归档条数')
            total+=count
    check(not wanted and len(days)==172 and total==906133,'清单回放')
    return rows,total
def validate(q,rows,table):
    fields=('company,form,filed,stamp0,null,true,finding,null' if table=='l' else
        "cik,form,replace(filed,'-',''),receipt,cutoff,strict_key,state0,finding")
    result=q('select adsh,edition,pos,modified,occurrences,'+fields+' from '+table)
    count=0
    while batch:=result.fetchmany(16384):
        for acc,d,pos,stamp,n,c,form,fd,at,cut,strict,state,finding in batch:
            count+=1
            records=rows.get(acc,())
            exact=[r for r in records if r[0]==(c,form,fd,acc,c)]
            if not exact:
                check((d,pos,stamp,n)==(None,)*4,'空映射')
                expect='NO_LINK' if acc is None else ('KEY_CONFLICT' if records else 'NOT_SEEN')
            else:
                check((d,pos,stamp,n)==(*(min(r[j] for r in exact) for j in (1,2,3)),len(records)),'版本定位')
                if len(records)>1:expect='MULTIPLE'
                elif not exact[0][-1]:expect='OTHER_VINTAGE'
                elif at is None:expect='NO_RECEIPT'
                else:expect='BEFORE_RECEIPT' if stamp<at else 'DATED_VERSION'
            check(state==expect,'独立时钟')
            if table=='f':
                if acc and strict is False:expect='IDENTITY_REVIEW'
                elif expect=='DATED_VERSION':expect='AFTER_CUTOFF' if stamp>cut else 'VERSION_BY_CUTOFF'
                check(finding==expect,'截止')
    return count
def headers(q,pins):
    cases=q("""select distinct company,adsh,form,filed,stamp0 from l where finding='MULTIPLE'
      or (old_state='ABSENT_IN_DAY' and finding='NOT_SEEN') union
      select distinct cik,adsh,form,replace(filed,'-',''),receipt from f
      where old_state='ABSENT_IN_DAY' or finding='MULTIPLE' order by 1,2""").fetchall()
    data=[]
    for c,a,form,fd,stamp in cases:
        h,r,u=location(dict(cik=c,acc=a))
        pin(pins,r,sha(r));pin(pins,h,read(r)['sha256'])
        text=h.read_text(errors='replace')
        def tags(k):return [v.strip() for v in re.findall('(?im)^<'+k+'>([^\r\n]*)',text)]
        check(read(r)['url']==u and a==tags('ACCESSION-NUMBER')[0] and c in tags('CIK')
              and form==tags('TYPE')[0] and fd==tags('FILING-DATE')[0],'原件身份')
        accepted=tags('ACCEPTANCE-DATETIME')[0]
        check(stamp.astimezone(NY).strftime('%Y%m%d%H%M%S')==accepted,'原件时刻')
        data.append((c,a,form,fd,accepted,tags('DATE-OF-FILING-DATE-CHANGE')[0],str(h),False))
    check(len(data)==11,'原件数')
    q('create temp table headers0 as select '+','.join('unnest(?) '+col for col in
       'company adsh form filed accepted_ny change_day src eligible'.split()),[list(v) for v in zip(*data)])
def compare(q,left,right):
    for a,b in [(left,right),(right,left)]:
        check(not q('('+a+') except all ('+b+') limit 1').fetchall(),'独立分母 '+a[:34])
def windows(q):
    compare(q,'select id,ref,dt,adsh,anchor,company,form,sym,type0,stamp0,filed,old_state from l',
      """select s.id,r.ref,s.dt,s.adsh,s.anchor,s.company,t.form,s.sym,s.type0,s.stamp0,t.filed,lo.finding
         from s join r on r.id=s.id and r.lo0=s.lo0 and r.stamp0=s.stamp0
         join ts t on t.company=s.company and t.adsh=s.adsh and t.day0=s.dt::date
         join lo on lo.id=s.id and lo.ref=r.ref and lo.anchor=s.anchor and lo.adsh=s.adsh where s.timing='MATCH'""")
    compare(q,'select security_id,d,idx,ticker,adsh,cik,form,filed,cutoff,amount_state,old_state,receipt,strict_key,eligible from f',
      """select u.security_id,u.d,u.idx,u.ticker,u.adsh,u.cik,u.form,u.filed,u.cutoff,u.amount_state,fo.finding,a.receipt,u.strict_key,false
         from req u join fo using(security_id,d,idx) join a using(idx)""")
    compare(q,'select * from x',"""select o.security_id,o.d,o.amount_state,o.phase,o.reason,o.cutoff,
        z.* exclude(security_id,d),xo.indexed_all,coalesce(z.n=z.matches,false),false from o join xo using(security_id,d)
        left join (select security_id,d,count(*) n,sum((finding='VERSION_BY_CUTOFF')::int) matches,
         sum((finding='OTHER_VINTAGE')::int),sum((finding='NOT_SEEN')::int),sum((finding='AFTER_CUTOFF')::int),
         max(case when finding='VERSION_BY_CUTOFF' then modified end) from f group by all) z using(security_id,d)""")
    q("""create temp table score as select id,ref,count(*) n,sum((finding='DATED_VERSION')::int) good,
        max(case when finding='DATED_VERSION' then modified end) last0,sum((finding='OTHER_VINTAGE')::int) edits,
        count(*) filter(dt<>edition) changed from l group by all""")
    q("""create temp view full0 as select a.*,c.cutoff_utc::timestamptz cutoff,b.n,b.good,b.last0,b.edits,b.changed
          from a0 a join clock0 c using(d,monthly,asof_day) left join score b using(id,ref)""")
    check(q("""select count(*),countif((ref is null)!=(n is null)),countif(not outside0),countif(cutoff is null)
          from full0""").fetchone()==(8823530,0,7612689,0),'全范围')
    compare(q,'select * from w',"""select a.id,a.d,a.monthly,a.asof_day,a.outside0,a.ref,a.kind,a.rel,a.cutoff,
         a.n,a.good,a.last0,a.edits,a.changed,case when a.ref is null then 'NO_PRIOR' when n>good then 'PENDING'
         when last0<=a.cutoff then 'VERSION_BY_CUTOFF' else 'AFTER_CUTOFF' end,wo.finding,false
         from full0 a left join wo using(id,d,monthly) where good+edits>0 or wo.finding is not null""")
def drift(db,pins):
    pin(pins,REJECTED,'137e4c423950a31a26c0998367c6ad3bb4bb9edaba7963b150d7234a8b877101')
    before=read(REJECTED)
    for src,h in before['source'].items():
        pin(pins,BACKUP if src.endswith('/publication_cross.py') else Path(src),h)
    for k,h in before['files'].items():
        pin(pins,REJECTED.parent/k,h)
        if k!='观察位置.parquet':check(read(FINAL)['files'][k]==h,'非关联范围漂移')
    db.read_parquet(str(REJECTED.parent/'观察位置.parquet')).create_view('before0')
    q=db.execute
    compare(q,'select * exclude(finding) from w','select * exclude(finding) from before0')
    q("""create temp table diff as select w.*,b.finding rejected_state from w join before0 b using(id,d,monthly)
       where w.finding is distinct from b.finding""")
    check(q("""select count(*),countif(outside0),countif(old_state is null and latest0>cutoff and
       finding='AFTER_CUTOFF' and rejected_state='VERSION_BY_CUTOFF' and not eligible) from diff""").fetchone()==(3713,82,3713),'时间修复')
    return dict(research=3631,outside=82,remaining=0)
def repeated(q):
    q("""create temp table retry as select 'market' scope0,cast(a.id as varchar) sid,a.d,a.monthly,cast(l.ref as bigint) locator,
       l.adsh,l.company,l.form,l.filed,l.stamp0,a.cutoff from l join full0 a using(id,ref) where finding='MULTIPLE'
       union all select 'fiscal',security_id,d,true,idx,adsh,cik,form,replace(filed,'-',''),receipt,cutoff from f where finding='MULTIPLE'""")
    q("""create temp table history0 as with detail as (select r.*,i.modified,i.original_day,
         e.company=r.company and e.owner0=r.company and e.form=r.form and e.filed=r.filed valid_key
         from retry r join e using(adsh) join i using(edition))
         select scope0,sid,d,monthly,locator,adsh,company,form,filed,stamp0,cutoff,
         countif(modified<=cutoff) seen_by_cut,countif(modified>cutoff) later,
         countif(modified<=cutoff)=1 and countif(valid_key and original_day and modified between stamp0 and cutoff)=1 preserved,
         false eligible from detail group by all""")
    check(q('select count(*) from retry').fetchone()==q('select count(*) from history0').fetchone(),'重复位置')
    lost=q("""select count(*),countif(h.preserved and h.later>0) from w left join history0 h
       on h.scope0='market' and h.sid=w.id::varchar and h.d=w.d and h.monthly=w.monthly and h.locator=w.ref
       where w.old_state='VERSION_BY_CUTOFF' and w.finding='PENDING'""").fetchone()
    check(lost==(7,7),'截止后重复')
    return [list(r) for r in q("""select scope0,preserved,count(*),countif(later>0) from history0 group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as folder:
        q=db.execute
        q("set timezone='UTC'")
        pins=bind(db)
        rows,n=original(q)
        legs,claims=validate(q,rows,'l'),validate(q,rows,'f')
        check((legs,claims)==(455916,660964),'双分母')
        headers(q,pins);windows(q)
        stats=dict(lines=n,targets=sum(map(len,rows.values())),legs=legs,claims=claims,headers=11,
                   repeated=repeated(q),preserved_previous=7,observations=8823530,months=346942,late_fix=drift(db,pins))
        files=persist(db,Path(folder),[('原件复验','headers0','adsh'),('重复登载对照','history0','scope0,sid,d,monthly,locator,adsh'),
           ('截止纠偏','diff','id,d,monthly')])
        for k,h in files.items():
            p=OUT/k
            if not p.exists():(Path(folder)/k).rename(p)
            check(sha(p)==h,'输出')
        check(all(sha(Path(k))==h for k,h in pins.items()),'输入')
        print(REPORT,save_new(REPORT,dict(source=pins,version=RULE,plan=sha(PLAN),snapshot=V,manual=sha(MANUAL),
            files=files,stats=stats,policy=POLICY,eligible=False,applied=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'披露跨日验收.lock'):run()
