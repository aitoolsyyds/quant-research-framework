"""Verify disclosure-day records from source bytes and a separately numbered market calendar."""
from ary_clock_v321 import *
from datetime import datetime
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo
from collections import Counter
import gzip
from ary_publication_days_v321 import attach
AUDITOR=Path(__file__).resolve()
def examine(db,key,parent,doc):
    pins=attach(db)
    q=db.execute
    check(doc['program']==sha(CODE) and doc['key']==key and not any(doc[k] for k in ('returns_read','labels_released','formal','eligible')),'route')
    for p,h in doc['pins'].items():check(sha(Path(p))==h,p)
    for name,h in doc['files'].items():bind(parent/name,h,pins)
    for v,f in [('results','时点分层'),('reg','registry'),('hits','items'),('headers','calendars')]:
        db.read_parquet(str(parent/(f+'.parquet'))).create_view(v)
    check(q("""select count(*),count(distinct(d,sid)),count(distinct accession),countif(eligible or hold_flag<>'HELD_CLOCK'),
       countif(registry_state='MATCH') from results""").fetchone()==(89716,89716,9114,0,89716),'base census')
    check(q("""select count(*) from (select * from board where g_rank is not null) b full join results t using(d,sid)
     where (b.idx,b.cik,b.file_day,b.reportperiod,b.accepted,b.accession,b.cutoff,b.post_update,b.g_rank,b.eq_rank,b.cm_rank,b.cg_rank)
     is distinct from (t.idx,t.cik,t.file_day,t.reportperiod,t.accepted,t.accession,t.cutoff,t.post_update,t.g_rank,t.eq_rank,t.cm_rank,t.cg_rank)""").fetchone()==(0,),'observations')
    check(q("""select count(*),count(distinct accession) from reg""").fetchone()==(9114,9114) and
      not q("""select 1 from results x left join reg r using(accession,cik) where r.form is distinct from '10-K' or r.period<>x.reportperiod
        or r.filed<>x.file_day or r.ts::timestamptz is distinct from x.accepted limit 1""").fetchall(),'registry')
    q("""create temp table cal as select session_date::date as d,"close"::timestamptz endpoint,row_number() over(order by session_date) seq
         from read_csv(?,all_varchar=true)""",[str(CAL)])
    check(q("""select count(*) from results r asof left join cal f on r.file_day::date>=f.d
       left join cal a on a.seq=f.seq+1 left join cal b on b.seq=f.seq+2 left join cal c on c.seq=f.seq+5 left join cal e on e.seq=f.seq+10
       where (r.t1,r.t2,r.t5,r.t10) is distinct from (a.endpoint,b.endpoint,c.endpoint,e.endpoint)
       or r.focus20<>coalesce(r.g_rank<=20 or r.eq_rank<=20 or r.cm_rank<=20 or r.cg_rank<=20,false)""").fetchone()==(0,),'calendar')
    cfg=read(ROOT/('覆盖-'+key+'.json'))
    expected={d:n for d,(s,n) in cfg['days'].items() if s=='ARCHIVED'}
    check(dict(q('select edition,src from headers').fetchall())==expected,'all days')
    target={r[0] for r in q('select distinct accession from results').fetchall()}
    check(len(target)==9114,'population')
    seen=defaultdict(list)
    subset=[]
    tz=ZoneInfo('America/New_York')
    for day,n in sorted(expected.items()):
        check(check_file(n)==cfg['files'][n],'daily hash')
        modified=parsedate_to_datetime(read(receipt(n))['modified'])
        op=gzip.open if n.endswith('.gz') else open
        with op(path(n),'rt',encoding='latin1') as f:
            for i,line in enumerate(f,1):
                if not line[0].isdecimal():continue
                issuer,_,form,filed,url=line.strip().split('|')
                adsh=Path(url).stem
                if adsh in target:
                    x=(day,i,issuer.zfill(10),form,filed,adsh,Path(url).parent.name.zfill(10))
                    subset.append(x)
                    seen[adsh].append((x,modified))
    check(Counter(q('select * from hits').fetchall())==Counter(subset),'all archive matches')
    stats=Counter()
    for acc,cik,d,accepted,state,matched in q('select distinct accession,cik,file_day,accepted,daily_state,day_match from results').fetchall():
        data=seen[acc]
        fit=[(r,t) for r,t in data if r[0]==d and r[2]==r[6]==cik and r[3]=='10-K' and r[4]==d.replace('-','')]
        if not data:reason='NOT_IN_INDEX' if d in expected else 'NO_INDEX'
        elif not fit:reason='DAILY_KEY_REVIEW'
        elif len(data)!=1:reason='DAILY_MULTIPLE'
        elif fit[0][1]<accepted:reason='METADATA_PRECEDES_ACCEPTANCE'
        elif fit[0][1].astimezone(tz).date().isoformat()!=d:reason='DAY_MATCH_OTHER_VINTAGE'
        else:reason='DAY_MATCH_SAME_VINTAGE'
        check(reason==state and matched==reason.startswith('DAY_MATCH_'),acc)
        stats[state]+=1
    check(sum(stats.values())==9114 and q("select count(*) from results where src is not null").fetchone()[0]==cfg['stats']['indexed_usages'],'coverage')
    return dict(stats)
def main(key):
    check(re.fullmatch('[0-9a-f]{16}',key),'key')
    parent=OUT/key
    guard(parent,3<<30)
    data=parent/'核对.json'
    with connect() as db:stats=examine(db,key,parent,read(data))
    r=parent/('独立复核-'+sha(AUDITOR)[:12]+'.json')
    proof=dict(program=sha(AUDITOR),input=sha(data),annual=stats,records=89716,formal=False,returns_read=False,labels_released=False)
    if not r.exists():write(r,proof)
    check(read(r)==proof,'receipt')
    record('05',r)
    print(r.name,sha(r),stats)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main(sys.argv[1])

