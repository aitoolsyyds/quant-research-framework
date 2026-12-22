"""Full byte-path replay independent of the incremental SQL and its CSV parser."""
import sys
from datetime import datetime
from collections import Counter,defaultdict
import publication_increment as inc
from publication_cross import index,apply
from publication_replay import compare
from publication_priority import (BIND,WORK,M,MANUAL,RULE,V,PLAN,Path,connect,read,guard,pin,check,sha,
                                  save_new,external_output_lock)
from daily_indexes import path,quarter
SCRIPT=Path(__file__)
OUT=WORK/'V2.2日清单重算对照'/sha(SCRIPT)[:16]
POLICY=dict(inc.POLICY,目标='独立核实完整日期集合与增量触及范围。按日主索引字节解码全量，再对新旧每个观察反查。',
    判断规则='保留截止后重登事实。重登申报仅在截止时点之前有唯一有效记录才保留单独的历史线索，仍不用于正式判断。')
def priority(q,log):
    cfg=read(BIND)
    # Start from the actual observation keys, instead of the prior reference tallies.
    q("""create temp table per_obs as select strptime(l.filed,'%Y%m%d')::date::varchar day0,
         a.id,a.d,a.monthly,a.outside0,bool_or(l.finding='NOT_SEEN') unseen
         from a0 a join l using(id,ref) group by all""")
    counts0=defaultdict(lambda:[0]*8)
    for d,n,u,o,m in q("""select day0,countif(not outside0),countif(not outside0 and unseen),countif(outside0),
                      countif(monthly and not outside0) from per_obs group by 1""").fetchall():
        counts0[d][3:7]=n,u,o,m
    for d,k in q('select dt,count(*) from l group by 1').fetchall():counts0[d][7]=k
    for d,k in q("select filed,count(distinct(id,ref)) from l group by 1").fetchall():
        counts0[datetime.strptime(d,'%Y%m%d').date().isoformat()][2]=k
    for d,k,n in q("""select filed,count(*),countif(amount_state='DIRECT_AMOUNTS')
          from req where adsh is not null group by 1""").fetchall():
        counts0[d][:2]=k,n
    check(counts0==cfg['stats'] and set(cfg['added'])=={d for d,r in counts0.items() if not r[0]},'观察日期')
    order=sorted(counts0)
    for i in (5,0,1,4):order.sort(key=lambda d:counts0[d][i],reverse=True)
    check(order==cfg['queue'],'优先次序')
    cats={}
    for d,(state,k) in log['days'].items():
        folder=quarter(d);cat=folder+'/index.json'
        if cat not in log['files']:
            check(state=='NO_DIRECTORY' and k==cat,'未取目录')
            continue
        if cat not in cats:
            cats[cat]={f['name'] for f in read(path(cat))['directory']['item']}
        listed={folder+'/master.'+d.replace('-','')+ext for ext in ['.idx','.idx.gz']
                if 'master.'+d.replace('-','')+ext in cats[cat]}
        if not listed:check(state=='NOT_LISTED' and k==cat,'未列')
        else:check(k in listed and state==('ARCHIVED' if k in log['files'] else 'NOT_ARCHIVED'),'有目录')
    check(dict(Counter(s for s,_ in log['days'].values()))==log['stats']['dates'],'清单统计')
def reprocess(db,log):
    q=db.execute
    for name,t in [('old_hits','w'),('old_legs','l'),('old_claims','f'),('old_month','x'),('old_items','e')]:
        q(f'create temp view {name} as select * from {t}')
    index(db,log)
    compare(q,'select * from calendars','select * from i union all select * from added')
    compare(q,'select * from items','select * from e union all select * from added_rows')
    apply(db)
    q("""create temp table newacc as select distinct adsh from items anti join i using(edition)""")
    for t,full in [('ld','legs'),('fd','claims')]:
        cols=','.join(x[0] for x in q('describe '+t).fetchall())
        compare(q,'select * from '+t,'select '+cols+' from '+full+' semi join newacc using(adsh)')
    compare(q,'select * from xd',"""select security_id,d,amount_state,old_all,n,early_n,indexed_all,eligible from months
           semi join (select distinct security_id,d from claims semi join newacc using(adsh)) z using(security_id,d)""")
    compare(q,'select * from wd',"""select * exclude(finding,old_state,eligible),coalesce(old_state,'PENDING'),finding,eligible
        from impacts semi join (select distinct id,ref from legs semi join newacc using(adsh)) z using(id,ref)""")
    # Include all unmodified rows in coverage checks. Column order is intentionally explicit.
    for t,src,full in [('ld','l','legs'),('fd','f','claims')]:
        cols=','.join(x[0] for x in q('describe '+src).fetchall() if x[0]!='old_state')
        compare(q,'select '+cols+' from '+full,'select '+cols+' from '+t+' union all select '+cols+' from '+src+' anti join newacc using(adsh)')
    check(not q("select 1 from months anti join xd using(security_id,d) where old_all<>indexed_all limit 1").fetchone(),'无关财报')
    check(not q("""select 1 from impacts anti join wd using(id,d,monthly) where finding is distinct from
        coalesce(old_state,case when ref is null then 'NO_PRIOR' else 'PENDING' end) limit 1""").fetchone(),'无关市场')
    for t,stamp in [('claims','modified'),('impacts','latest0')]:
        check(not q(f"""select 1 from {t} where eligible or cutoff is null or
           (finding in ('VERSION_BY_CUTOFF','AFTER_CUTOFF') and (({stamp}<=cutoff) is distinct from
           (finding='VERSION_BY_CUTOFF'))) limit 1""").fetchone(),'观察时间')
def repeats(q):
    rows=defaultdict(list)
    for a,c,t,d,o,m,s in q("""select adsh,company,form,filed,owner0,modified,original_day
          from evidence0 semi join newacc using(adsh) where occurrences>1""").fetchall():
        rows[a].append((c,t,d,o,m,s))
    expected={}
    for kind,sid,d,mo,k,a,anc,c,t,fd,stamp,cut in q("""select 'market',cast(u.id as varchar),u.d,u.monthly,l.ref,
          l.adsh,l.anchor,l.company,l.form,l.filed,l.stamp0,u.cutoff
          from impacts u join legs l using(id,ref) semi join newacc n on l.adsh=n.adsh where l.finding='MULTIPLE'
          union all select 'fiscal',security_id,d,true,idx,adsh,null,cik,form,replace(filed,'-',''),receipt,cutoff
          from claims semi join newacc using(adsh) where finding='MULTIPLE'""").fetchall():
        past=[r for r in rows[a] if r[4]<=cut]
        valid=len(past)==1 and past[0][:4]==(c,t,fd,c) and past[0][5] and stamp is not None and past[0][4]>=stamp
        expected[(kind,sid,d,mo,k,a,anc,c,t,fd,stamp,cut)]=(len(past),len(rows[a])-len(past),valid,False)
    for r in q("select * from repeated").fetchall():check(expected.pop(r[:12],None)==r[12:],'重登')
    check(not expected,'缺重登')
def summary(q):
    result={}
    for name,sql in [
       ('archive','select count(*),sum(n),countif(original_day) from calendars'),
       ('venues',"""select outside0,count(*),countif(old_state='VERSION_BY_CUTOFF'),countif(finding='VERSION_BY_CUTOFF'),
         countif(finding='AFTER_CUTOFF'),countif(finding='PENDING'),countif(finding='NO_PRIOR') from impacts group by 1 order by 1"""),
       ('fiscal',"""select count(*),countif(old_state='VERSION_BY_CUTOFF'),countif(finding='VERSION_BY_CUTOFF'),countif(finding='NO_LINK') from claims"""),
       ('months',"""select count(*),count(n),countif(old_all),countif(indexed_all),
         countif(indexed_all and amount_state='DIRECT_AMOUNTS') from months"""),
       ('joint',"""select count(*),countif(kind='NASDAQ_COMMON_HINT') from months m join impacts i
          on m.security_id='SHARADAR:'||i.id and m.d=i.d and i.monthly where not i.outside0
          and i.finding='VERSION_BY_CUTOFF' and m.indexed_all and m.amount_state='DIRECT_AMOUNTS'"""),
       ('added_keys',"""select count(*),sum(uses0),sum(unknown0) from counts0 semi join
          (select id,ref from ld where strptime(filed,'%Y%m%d')::date::varchar in (select edition from added)
           and replace(filed,'-','') not in (select replace(filed,'-','') from f where adsh is not null)) v using(id,ref)""")]:
        result[name]=[list(r) for r in q(sql).fetchall()]
    return result
def run(key):
    guard(OUT,5<<30)
    with connect() as db:
        q=db.execute
        q("set timezone='UTC'")
        log,new,pins=inc.prepare(db,key)
        base=inc.OUT/key
        doc=base/'增量核对.json'
        incmeta=read(doc)
        check(incmeta['source']==pins and not incmeta['eligible'] and not incmeta['applied'] and
              incmeta['policy']==inc.POLICY and incmeta['snapshot']==V and incmeta['version']==RULE and
              incmeta['plan']==sha(PLAN) and incmeta['manual']==sha(MANUAL) and incmeta['coverage']==log['stats'],'增量版本')
        pin(pins,SCRIPT,sha(SCRIPT));pin(pins,doc,sha(doc))
        for n,t,_ in inc.TABLES:
            p=base/(n+'.parquet')
            db.read_parquet(pin(pins,p,incmeta['files'][p.name])).create_view(t)
        priority(q,log)
        reprocess(db,log)
        repeats(q)
        check(inc.stats(q)==incmeta['stats'],'分母')
        result=summary(q)
        check(all(sha(Path(k))==v for k,v in pins.items()),'输入')
        p=OUT/key/'全量独立复验.json'
        p.parent.mkdir(parents=True,exist_ok=True)
        print(p,save_new(p,dict(source=pins,stats=result,coverage=log['stats'],policy=POLICY,version=RULE,
           plan=sha(PLAN),manual=sha(MANUAL),snapshot=V,eligible=False,applied=False)),result)
if __name__=='__main__':
    with external_output_lock(M/'披露跨日验收.lock'):run(sys.argv[1])
