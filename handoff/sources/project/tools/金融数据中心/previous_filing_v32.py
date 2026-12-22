"""Controlled C-only comparison, retaining every original hold and the original orders."""
from collections import defaultdict, Counter
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,guard,check,read,write,sha,external_output_lock
from trial_v32 import task_check,record,csvfile
from freeze_previous_filing_v32 import BASE,FOLDER,LOCK,ROOT,EARLY,PK,eligible,ratio
from history_boards_v32 import pin,twice,positions,ratio as price_ratio
from normalize import connect
from research_gp_packages import persist

SCRIPT=Path(__file__).resolve()
RESULT=FOLDER/sha(SCRIPT)[:16]

def setup(db):
    check(sha(LOCK)=='1c6c995e80eee49f0e71cd717e6e7df54fe271428f66a022d0b28b7c8bbcf3ef','policy')
    pins=read(LOCK)['inputs']
    check(all(sha(Path(p))==h for p,h in pins.items()),'policy drift')
    pin(LOCK,sha(LOCK),pins)
    for parent,name,view in [(EARLY,'旧锚点分流','candidate'),(EARLY,'早期报表引用','refs'),(PK,'输入与季包','reports')]:
        f=parent.parent/(name+'.parquet')
        db.read_parquet(pin(f,read(parent)['files'][f.name],pins)).create_view(view)
    history=[]
    for yr,h in read(ROOT)['parts'].items():
        doc=BASE/yr/'核对.json'
        pin(doc,h,pins)
        history.append(pin(doc.parent/'月末诊断.parquet',read(doc)['files']['月末诊断.parquet'],pins))
    db.read_parquet(history).create_view('history')
    db.execute("set timezone='UTC'")
    db.execute("""create temp table review as select c.*,a.gp_gap,a.pool_gap,a.m_pos,
          p.exact prev_exact,p.gp_gap prev_gap,p.route prev_route,p.cutoff prev_cut,p.reportperiod prev_end
          from candidate c join history a on a.sid=c.security_id and a.d=c.d and a.cutoff=c.cutoff
          left join history p on p.sid=c.security_id and p.d=c.previous_d""")
    check(db.execute("""select count(*),count(distinct(security_id,d)),countif(released or anchor_time<=cutoff)
             from review""").fetchall()==[(111517,111517,0)],'census')
    return pins

def recover(db):
    q=db.execute
    legs=defaultdict(list)
    for row in q("""select r.security_id,r.d,r.idx,r.slot,r.route,r.dimension,r.cutoff,r.modeled,r.original_cik,
           r.cik,r.currency,r.reportperiod,r.fq,r.strict_link,r.on_time,r.index_hint,r.age,b.assets,b.gp,b.revenue,b.cor
           from refs r join review v using(security_id,d)
           join reports b on b.idx=r.idx and b.security_id=r.security_id and r.reportperiod=b.reportperiod
                and b.dimension=r.route and r.cik=b.cik and r.currency=b.currency
           where v.evidence_match order by 1,2,4""").fetchall():
        legs[row[:2]].append(row)
    data={}
    statuses=Counter()
    cur=q("select * from review order by d,security_id")
    fields=[r[0] for r in cur.description]
    for raw in cur.fetchall():
        r=dict(zip(fields,raw))
        if not eligible(r):
            statuses[r['earlier_state'] if r['earlier_state']!='EARLIER_CANDIDATE' else 'EVIDENCE_INCOMPLETE']+=1
            continue
        if r['pool_gap'] or r['gp_gap']!='MODEL_ANCHOR_AFTER_CUTOFF' or r['prev_gap']:
            statuses['OTHER_HOLD']+=1
            continue
        key=r['security_id'],r['d']
        items=legs[key]
        n={'ARY':1,'ARQ':4}[r['route']]
        check([v[2] for v in items]==r['earlier_ids'] and len(items)==n and
            r['prev_route']==r['route'] and r['prev_cut']<r['cutoff'] and items[-1][11]==r['prev_end'],'previous window')
        check(len({v[10] for v in items})==len({v[8] for v in items})==1 and
             all(v[3]==i and v[4]==v[5]==r['route'] and v[7]<=v[6]==r['cutoff'] and
                 v[8]==v[9] and v[8] and v[10] and all(v[13:16]) and 5<=v[16]<=32 for i,v in enumerate(items,1)),'link')
        check(n==1 or (len({v[12]-v[3] for v in items})==1 and len({v[16]+3*v[3] for v in items})==1),'quarter sequence')
        value=ratio(r['route'],[(v[18],v[19],v[20],v[17]) for v in items])
        if value is None:
            statuses['UNSUPPORTED_AMOUNT']+=1
            continue
        check(value==Fraction(r['prev_exact']) and key not in data,'arithmetic')
        data[key]=value
        statuses[r['route']]+=1
    check(sum(statuses.values())==111517,'statuses')
    q('create temp table additions(sid varchar,d varchar,alternative varchar)')
    db.executemany('insert into additions values (?,?,?)',[(s,d,str(v)) for (s,d),v in data.items()])
    q("""create temp table alternatives as select r.security_id sid,r.d,r.cutoff,r.previous_d,r.prev_end,
        r.route,r.earlier_age,r.earlier_ids,r.evidence_match,r.gp_gap,r.earlier_state,r.pool_gap,r.m_pos,
        a.alternative,'C' diagnostic_grade,false usable from review r left join additions a on
        r.security_id=a.sid and r.d=a.d""")
    return data,dict(statuses)

def ordered(m,g):
    joint=m.keys() & g.keys()
    a,b=[twice({s:vals[s] for s in joint}) for vals in [m,g]]
    return [positions(g),positions(a),positions(b),positions({s:a[s]+b[s] for s in joint})]

def sensitivity(db,extra):
    months=defaultdict(list)
    for r in db.execute("""select d,sid,x,y,m_pos,exact,g_pos,cm_pos,cg_pos,eq_pos from history order by 1,2""").fetchall():
        months[r[0]].append(r[1:])
    changes=[]
    by_month=[]
    for d,rows in months.items():
        m={r[0]:price_ratio(r[1],r[2]) for r in rows if r[3]}
        g={r[0]:Fraction(r[4]) for r in rows if r[5]}
        additions={r[0]:extra[r[0],d] for r in rows if (r[0],d) in extra}
        check(not g.keys()&additions.keys(),'overwrite')
        prior=ordered(m,g)
        updated=ordered(m,g|additions)
        for i,k in enumerate(['g','cm','cg','eq']):
            a,b=prior[i],updated[i]
            check(a=={r[0]:r[5+i] for r in rows if r[5+i]} and a.keys()<=b.keys(),'control')
            old,new=[set(s for s in x if x[s]<=20) for x in (a,b)]
            by_month.append([d,k,len(a),len(b),len(new-old),len(old-new),sum(b.get(s)!=a[s] for s in old),len(a)<20,len(b)<20])
            for s in sorted(b):
                if s not in a or a[s]!=b[s]:changes.append((d,k,s,a.get(s),b[s]))
    check(len(by_month)==528,'periods')
    return changes,by_month

def main():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(RESULT)
        pins=setup(db)
        extra,states=recover(db)
        changes,periods=sensitivity(db,extra)
        db.execute("""create temp table shifts as select unnest(?::varchar[]) d,unnest(?::varchar[]) variant,
            unnest(?::varchar[]) sid,unnest(?::integer[]) old_rank,unnest(?::integer[]) diagnostic_rank""",
            list(map(list,zip(*changes))))
        stats={}
        for k in ['g','cm','cg','eq']:
            sub=[r for r in periods if r[1]==k]
            stats[k]=dict(before=sum(r[2] for r in sub),after=sum(r[3] for r in sub),entered=sum(r[4] for r in sub),
                left=sum(r[5] for r in sub),periods_changed=sum(r[4]>0 for r in sub),below_before=sum(r[7] for r in sub),
                below_after=sum(r[8] for r in sub))
        with TemporaryDirectory(dir=FOLDER) as td:
            part=Path(td)/'part'
            part.mkdir()
            files=persist(db,part,[('原阻塞键与补充证据','alternatives','d,sid'),('名次变动','shifts','d,variant,sid')])
            csvfile(part/'同池变化.csv',[['观察日','分支','原数量','情景数量','进入前20','离开前20','原前20位置改变','原不足20','情景不足20']]+periods)
            files['同池变化.csv']=sha(part/'同池变化.csv')
            report=dict(version=sha(SCRIPT),rules=sha(LOCK),sources=pins,scope='同一原报分支独立诊断。非历史可用性证明，不替代旧榜。',grade='C',formal=False,returns_read=False,changed=0,
                evidence=states,stats=stats,files=files)
            p=RESULT/'较早原报比较.json'
            if not RESULT.exists():
                write(part/p.name,report)
                part.rename(RESULT)
            check(read(p)==report,'stable receipt')
            check(all(sha(RESULT/f)==h for f,h in files.items()),'stable output')
            record('05',p)
            print(p,sha(p),states,stats)

if __name__=='__main__':main()
