"""Reconcile period counts independently by set and isolate the timing-sensitive intersection."""
from collections import Counter
from pathlib import Path
from center import M, check, guard, read, sha, write, external_output_lock
from normalize import connect
from research_gp_clock import REPORT
from research_v3 import PLAN, MOM, GP, ROC, NATR

TRIAL=M/'V3.0历史同池输入-95ccda5bce1efb3a.json'
INDEX=PLAN/'首批研究核验-v1/逐批索引.parquet'


def verify():
    check(sha(TRIAL)=='7c9d6c1b0c56b4f4dc18f2e602b608bb4a9e782bab1edb3b9cbaa13667fdcacf','trial')
    check(sha(REPORT)=='5c7aad2955e83c9ee8c942747a547e25bd7748853c0ff40f624f08ded3156ef9','anchors')
    ref=read(TRIAL)
    check(sha(INDEX)==ref['index'],'index')
    anchors=REPORT.parent/'截止日与备选.parquet'
    check(sha(anchors)==read(REPORT)['files'][anchors.name],'hold table')
    checks={}
    with connect() as db:
        db.execute("set threads=3")
        for source,name,field in [(MOM,'mom','modeled_return'),(GP,'gp','modeled_ratio'),
                                  (ROC,'roc','modeled_roc_pct'),(NATR,'risk','modeled_natr_pct')]:
            files=db.execute('select result,result_sha256 from read_parquet(?) where source=?',[str(INDEX),source]).fetchall()
            check(len(files)==132 and all(sha(Path(f))==h for f,h in files),name)
            extra=',reason' if source==GP else ''
            db.execute(f"""create temp table {name} as select security_id,observation_date d,
                cutoff_utc::timestamptz cutoff,{field} is not null ok {extra}
                from read_parquet(?,union_by_name=true)""",[[p for p,h in files]])
        for line,a,b in [('long','mom','gp'),('short','roc','risk')]:
            # Reconstruct each marginal and the intersection without relying on the original join.
            counts={}
            for name,sql in [('all_a',f'select * from {a}'),('all_b',f'select * from {b}'),
                        ('a',f'select * from {a} where ok'),('b',f'select * from {b} where ok'),
                        ('both',f'select * from {a} where ok and exists (select 1 from {b} where {b}.ok and '
                             f'{a}.security_id={b}.security_id and {a}.d={b}.d and {a}.cutoff={b}.cutoff)')]:
                counts[name]=dict(db.execute(f'select d,count(*) from ({sql}) group by d').fetchall())
            dates=ref['periods'][line]
            check(set(dates)==set(counts['all_a'])==set(counts['all_b']),line)
            for date,row in dates.items():
                c=Counter(row['counts'])
                check([counts[k].get(date,0) for k in ('all_a','all_b','a','b','both')]==
                      [c['total'],c['total'],c['first_only']+c['both'],c['second_only']+c['both'],c['both']],date)
            checks[line]=len(dates)
            for name in [a,b]:
                if line=='short':
                    db.execute(f'drop table {name}')
        db.execute("""create temp table timing as select a.security_id,a.d,a.cutoff,m.ok as has_momentum,
            a.earlier_state,a.receipt,a.route,a.anchor_time,a.earlier_versions,a.notice_review
            from read_parquet(?) a join gp g using(security_id,d,cutoff)
            join mom m using(security_id,d,cutoff) where not g.ok and g.reason='MODEL_ANCHOR_AFTER_CUTOFF'""",
            [str(anchors)])
        n=ref['summary']['long']['missing_second']['MODEL_ANCHOR_AFTER_CUTOFF']
        check(db.execute('select count(*),count(distinct (security_id,d)),countif(anchor_time>cutoff) from timing').fetchone()==(n,n,n),'anchor alignment')
        cross=db.execute("""select has_momentum, earlier_state, receipt, route,
            count(*),countif(earlier_versions),countif(notice_review)
            from timing group by all order by all""").fetchall()
        counts=db.execute("""select countif(has_momentum),
              countif(has_momentum and earlier_state='EARLIER_CANDIDATE'),
              countif(not has_momentum) from timing""").fetchone()
    return dict(code=sha(Path(__file__)),input_digest=sha(TRIAL),clock_digest=sha(REPORT),
                verified_periods=checks,held=n,with_momentum=counts[0],earlier_candidates_with_momentum=counts[1],
                without_momentum=counts[2],columns=['has_momentum','earlier_state','receipt','route','keys',
                'earlier_versions','notice_review'],groups=[list(x) for x in cross],selected=0,applied=0,
                formal=False,returns_read=False,status='HELD_CLOCK',
                scope='备选仅为查证线索，接收时间不证明当时可见，未替换选报规则或调用收益。')


if __name__=='__main__':
    guard(M)
    with external_output_lock(M/'V3.0.lock'):
        data=verify()
        out=M/('V3.0同池复核与财报时点-'+data['code'][:16]+'.json')
        guard(out)
        if not out.exists():
            write(out,data)
        check(read(out)==data,'readback')
        print(out,sha(out),{k:v for k,v in data.items() if k not in ('groups','columns')})
