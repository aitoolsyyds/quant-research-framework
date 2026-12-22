"""Forensic query only. Never imported by feature, release or training code."""
import sys,re,json
from datetime import date
from publication_replay import (bind,connect,REPORT,FINAL,DIGEST,read,sha,check,V,PLAN,MANUAL,RULE,Path)
PROOF='76f2f827c01ea895244939dadc7fc5ea2228c22e3137213e5f835bf840573b45'
def setup(db):
    db.execute("set timezone='UTC'")
    check(sha(REPORT)==PROOF and sha(FINAL)==DIGEST,'诊断版本')
    d=read(REPORT)
    check(d['snapshot']==V and d['version']==RULE and d['plan']==sha(PLAN) and d['manual']==sha(MANUAL)
        and not d['eligible'] and not d['applied'] and d['source'][str(FINAL)]==DIGEST,'独立复核')
    bind(db)
    for t,k in [('history','重复登载对照'),('fix','截止纠偏'),('header0','原件复验')]:
        f=REPORT.parent/(k+'.parquet')
        check(sha(f)==d['files'][f.name],'独立诊断文件')
        db.read_parquet(str(f)).create_view(t)
def review(db,snapshot,sid,day,freq):
    check(snapshot==V and re.fullmatch('SHARADAR:[1-9][0-9]*',sid) and day==date.fromisoformat(day).isoformat()
        and freq in ('day','month'),'参数')
    m=freq=='month'
    i=int(sid.split(':')[1])
    def rows(sql,*values):
        c=db.execute(sql,list(values))
        return [dict(zip([x[0] for x in c.description],r)) for r in c.fetchall()]
    keys=rows("""select a.id,a.d,a.monthly,a.asof_day,a.outside0,a.ref,c.cutoff_utc::timestamptz cutoff,
       w.latest0,coalesce(w.finding,case when a.ref is null then 'NO_PRIOR' else 'PENDING' end) finding,
       z.id is not null corrected from a0 a join clock0 c using(d,monthly,asof_day)
       left join w using(id,d,monthly) left join fix z using(id,d,monthly) where a.id=? and a.d=? and a.monthly=?""",i,day,m)
    check(len(keys)<=1,'重键')
    market=keys[0] if keys else None
    legs=[] if market is None else rows("""select adsh,company,form,stamp0,filed,edition,pos,modified,finding from l
        where id=? and ref=? order by adsh,anchor""",i,market['ref'])
    fiscal=rows("select * from x where security_id=? and d=?",sid,day) if m else []
    claims=rows("""select idx,adsh,cik,form,filed,receipt,edition,pos,modified,finding from f
        where security_id=? and d=? order by idx""",sid,day) if m else []
    repeat=rows("""select * from history where sid in (?,?) and d=? and monthly=? order by scope0,adsh,locator""",str(i),sid,day,m)
    acc=sorted({u['adsh'] for u in legs+claims if u['adsh']})
    sources=rows("""select e.*,i.src,i.modified,i.original_day from e join i using(edition)
       where adsh in (select unnest(?)) order by edition,pos""",acc) if acc else []
    headers=rows('select * from header0 where adsh in (select unnest(?)) order by adsh',acc) if acc else []
    return dict(snapshot=V,security_id=sid,day=day,frequency=freq,review_only=True,eligible=False,applied=False,
        market=market,legs=legs,fiscal=fiscal,claims=claims,repeated=repeat,archives=sources,headers=headers,
        status='OBSERVED' if market or fiscal else 'NO_OBSERVATION',proof=PROOF,report=str(REPORT),
        limit='只读回查，含后续重复和修订。不可作为特征、首发时间或供应商到达证明。')
def test():
    with connect() as db:
        setup(db)
        def see(i,d,f='month'):
            obj=review(db,V,'SHARADAR:'+str(i),d,f)
            check(obj['review_only'] and not obj['eligible'] and not obj['applied'],'边界')
            return obj
        a=see(124734,'2025-03-31')['market']
        check(a['corrected'] and a['finding']=='AFTER_CUTOFF' and a['latest0']>a['cutoff'],'月末')
        b=see(110392,'2025-03-31','day')
        check(b['market']['corrected'] and b['market']['finding']=='AFTER_CUTOFF' and not b['claims'] and not b['fiscal'],'日频')
        c=see(198466,'2020-07-31')
        check(c['repeated'][0]['preserved'] and c['repeated'][0]['later'] and c['market']['finding']=='PENDING','后续重复')
        d=see(187866,'2020-11-30')
        check(any(u['finding']=='MULTIPLE' for u in d['claims']) and not d['fiscal'][0]['indexed_all'],'财报版本')
        e=see(632710,'2025-06-30')
        check(e['fiscal'][0]['indexed_all'] and e['market']['finding']=='VERSION_BY_CUTOFF' and e['archives'],'双命中')
        check(see(632710,'1900-01-01')['status']=='NO_OBSERVATION','缺记录')
        for v,s,f in [('unbound','SHARADAR:632710','month'),(V,'632710','day'),(V,'SHARADAR:632710','feature')]:
            try:review(db,v,s,'2025-06-30',f)
            except ValueError:continue
            raise ValueError('错误参数')
    return 9
if __name__=='__main__':
    if sys.argv[1:]==['test']:print(test())
    else:
        check(len(sys.argv)==5,'snapshot SHARADAR:id YYYY-MM-DD day|month')
        with connect() as db:
            setup(db)
            print(json.dumps(review(db,*sys.argv[1:]),ensure_ascii=False,default=str))
