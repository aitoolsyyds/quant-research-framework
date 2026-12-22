"""Independently test the same ordered report IDs, timing and every shifted rank."""
from pathlib import Path
from center import check,external_output_lock,M,read,write,sha
from normalize import connect
from trial_v32 import task_check,record
from previous_filing_v32 import RESULT
from freeze_previous_filing_v32 import BASE,LOCK,EARLY
from history_boards_v32 import CENSUS
from verify_trial_v32 import rows
from fractions import Fraction
from collections import defaultdict
from bisect import bisect_left,bisect_right

def audit():
    task_check()
    p=RESULT/'较早原报比较.json'
    check(sha(p)=='292938597cfc81c0d9ca37426ce572ff739b1586469b2270e7d1dcf14791ffa8','parent')
    r=read(p)
    check(all(sha(RESULT/k)==v for k,v in r['files'].items()) and sha(LOCK)==r['rules'],'file changed')
    prior=CENSUS.parent/'长线逐键.parquet'
    check(sha(prior)==read(CENSUS)['files'][prior.name] and sha(CENSUS)=='751b404e04d245c5ded59d587f165e65a28cfc6512f80e6aae16e0499fe9f344','previous keys')
    ref=EARLY.parent/'早期报表引用.parquet'
    check(sha(ref)==r['sources'][str(ref)],'references')
    with connect() as db:
        q=db.execute
        q("set timezone='UTC'")
        db.read_parquet(str(RESULT/'原阻塞键与补充证据.parquet')).create_view('o')
        db.read_parquet(str(prior)).create_view('f')
        db.read_parquet(str(ref)).create_view('refs')
        year_files=[str(BASE/str(y)/'月末诊断.parquet') for y in range(2015,2026)]
        check(all(sha(Path(h))==r['sources'][h] for h in year_files),'initial series')
        db.read_parquet(year_files).create_view('h')
        check(q("""select count(*),count(distinct(sid,d)),count(alternative),countif(usable)
           from o""").fetchall()==[(111517,111517,1660,0)],'base')
        check(q("""select count(*),count(distinct(o.sid,o.d)) from o
            join f a on o.sid=a.security_id and o.d=a.d and a.phase='ANCHOR' and o.cutoff=a.cutoff
            join f b on o.sid=b.security_id and o.previous_d=b.d and b.phase='FINITE' and b.cutoff<o.cutoff
            join h p on o.sid=p.sid and p.d=b.d and p.gp_gap is null and p.last_receipt<=b.cutoff
            where o.alternative is not null and a.earlier_ids=b.ids and b.ids=o.earlier_ids
                and a.earlier_route=b.route and o.route=b.route and o.alternative=p.exact
                and o.gp_gap='MODEL_ANCHOR_AFTER_CUTOFF' and o.pool_gap is null and o.previous_d<o.d
                and date_diff('month',p.reportperiod::date,o.d::date) between 5 and 18""").fetchall()==[(1660,1660)],'archived values')
        check(q("""select count(*) from o join refs r on o.sid=r.security_id and o.d=r.d
             where o.alternative is not null and r.on_time and r.modeled<=o.cutoff and r.strict_link and r.index_hint
             and r.idx=o.earlier_ids[r.slot] and r.age between 5 and 32""").fetchall()==[(1276+4*384,)],'report clocks')
        changes={(day,k,sid):(a,b) for day,k,sid,a,b in q('select * from read_parquet(?)',[str(RESULT/'名次变动.parquet')]).fetchall()}
        daily=defaultdict(list)
        for row in q("""select h.d,h.sid,h.m_pos,h.g_pos,h.cm_pos,h.cg_pos,h.eq_pos,
                 if(h.g_pos is not null,h.exact,o.alternative) amount from h left join o using(sid,d)
                 where amount is not null""").fetchall():daily[row[0]].append(row[1:])
        counts={}
        for d,group in daily.items():
            by_id={v[0]:v for v in group}
            vals={v[0]:Fraction(v[-1]) for v in group}
            both=[k for k in vals if by_id[k][1]]
            # Recompute local momentum order from the original solo midrank (including ties).
            scores=dict(q('select sid,m2 from h where d=? and m_pos is not null',[d]).fetchall())
            def points(series):
                v=sorted(series[s] for s in both)
                return {s:bisect_left(v,series[s])+bisect_right(v,series[s]) for s in both}
            a,b=points(scores),points(vals)
            for j,(k,x) in enumerate([('g',vals),('cm',a),('cg',b),('eq',{s:a[s]+b[s] for s in both})]):
                old={s:v[2+j] for s,v in by_id.items() if v[2+j] is not None}
                new=sorted(x,key=lambda s:(-x[s],s))
                for i,s in enumerate(new,1):
                    if old.get(s)!=i:check(changes.pop((d,k,s))==(old.get(s),i),'rank')
                left={s for s in old if old[s]<=20}
                top=set(new[:20])
                counts[d,k]=[len(old),len(new),len(top-left),len(left-top),sum(new[old[s]-1]!=s for s in left)]
        check(len(counts)==528 and not changes,'rank census')
        for entry in rows(RESULT/'同池变化.csv'):
            d,k,*rest=list(entry.values())
            check(counts.pop((d,k))==list(map(int,rest[:5])),'summary')
        check(not counts,'periods')
    meta=dict(parent=sha(p),verifier=sha(Path(__file__)),windows=1660,refs=2812,comparisons=528,
             returns_read=False,formal=False,scope='核对前期相同有序行号、接收时间与场景名次。无公开时钟或真实历史到达证明。')
    dest=RESULT/('独立核对-'+meta['verifier'][:12]+'.json')
    if not dest.exists():write(dest,meta)
    check(read(dest)==meta,'verification')
    record('05',dest)
    print(dest,sha(dest))

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):audit()
