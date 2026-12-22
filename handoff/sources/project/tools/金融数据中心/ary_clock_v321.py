"""Annual evidence by accession and observation. Diagnostic only, no labels."""
import hashlib,json,re,sys
from collections import defaultdict
from tempfile import TemporaryDirectory
from bisect import bisect_right
from zipfile import ZipFile
from ary_publication_days_v321 import ROOT,PLAN,plan,check,sha,guard,M,read,Path,external_output_lock,connect,bind,FILE
from daily_indexes import path,receipt,check_file
import publication_cross
from whole_pool_clock_v321 import RECEIPT,BIND,PACKAGE,filings,verify
from research_gp_replay import CAL,roster
from center import write
from trial_v32 import record,csvfile
CODE=Path(__file__).resolve()
OUT=ROOT/('时点分层-'+sha(CODE)[:12])
CALHASH='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'
def start(db,key):
    check(re.fullmatch('[0-9a-f]{16}',key),'snapshot key')
    cfg=plan(db)
    pins=cfg['pins'].copy()
    bind(PLAN,'0262a4ef82e840d9ba86a7e09d06b9d0e02a6f753a22611942083f0fb647f690',pins)
    check(cfg==read(PLAN),'plan')
    f=ROOT/('覆盖-'+key+'.json')
    doc=read(f)
    check(hashlib.sha256(json.dumps(doc,sort_keys=True).encode()).hexdigest()[:16]==key and
          doc['binding']==sha(PLAN) and set(doc['days'])==set(cfg['queue']) and not doc['eligible'],'coverage')
    pins[str(f)]=sha(f)
    for name,h in doc['files'].items():
        check(check_file(name)==h,'change')
    for d,(state,k) in doc['days'].items():
        if state=='ARCHIVED':check(k in doc['files'],'missing')
    bind(CAL,CALHASH,pins)
    pins[str(FILE)]=sha(FILE)
    pins[str(Path(publication_cross.__file__))]=sha(Path(publication_cross.__file__))
    check(verify()==BIND[RECEIPT],'registry')
    pins[str(RECEIPT)]=BIND[RECEIPT]
    pins[str(PACKAGE)]=read(RECEIPT)['digest']
    q=db.execute
    q('create temp table obs as select * from board where g_rank is not null')
    q('create temp table annual as select distinct accession,cik,file_day,reportperiod,accepted from obs')
    check(q('select count(*),count(distinct accession),count(distinct cik) from annual').fetchone()==(9114,9114,1691),'population')
    q('create temp view req as select accession adsh from annual')
    q('create temp view s as select * from req where false')
    q('create temp table old_items(edition varchar,pos integer,company varchar,form varchar,filed varchar,adsh varchar,owner0 varchar)')
    publication_cross.index(db,doc)
    return pins,doc
def compare(db,doc):
    q=db.execute
    keys=defaultdict(set)
    for c,a in q('select cik,accession from annual').fetchall():keys[c].add(a)
    archive=[]
    with ZipFile(PACKAGE) as z:
        for c in sorted(keys):
            for a,form,_,day,period,ts,primary,num in filings(z,c,'10-K'):
                if a in keys[c]:archive.append((a,c,form,day,period,ts,primary,num))
    q('create temp table registry as select '+','.join('unnest(?) '+k for k in 'accession cik form filed period ts doc file_no'.split()),[list(v) for v in zip(*archive)])
    q("""create temp table comp as with entry as (
        select accession,cik,count(*) n,min(form) form,min(filed) filed,min(period) period,min(ts) ts,min(doc) doc
        from registry group by all), raw as (
        select a.*,e.n,e.form,e.filed,e.period,e.ts,e.doc,try_cast(e.ts as timestamptz) rechecked,
          c.src,c.original_day,c.modified,j.pos,j.occurrences,p.adsh seen,j.adsh found
        from annual a left join entry e using(accession,cik)
        left join calendars c on c.edition=a.file_day
        left join present p on p.adsh=a.accession left join keys0 j on j.adsh=a.accession and
        j.company=a.cik and j.edition=a.file_day and j.form='10-K' and j.filed=replace(a.file_day,'-',''))
        select *,case when n is null then 'NO_REGISTRY' when n<>1 then 'MULTIPLE'
          when form<>'10-K' or filed<>file_day or period<>reportperiod then 'REGISTRY_KEY'
          when rechecked is distinct from accepted then 'TIMESTAMP_REVIEW' else 'MATCH' end registry_state,
          case when seen is not null and found is null then 'DAILY_KEY_REVIEW' when src is null then 'NO_INDEX'
          when seen is null then 'NOT_IN_INDEX' when occurrences<>1 then 'DAILY_MULTIPLE'
          when modified<accepted then 'METADATA_PRECEDES_ACCEPTANCE' when not original_day then 'DAY_MATCH_OTHER_VINTAGE'
          else 'DAY_MATCH_SAME_VINTAGE' end daily_state from raw""")
    check(q('select count(*) from comp').fetchone()==(9114,),'no fan-out')
    sessions=roster()[0]
    days=sorted(sessions)
    times=[]
    for d in sorted(doc['days']):
        i=bisect_right(days,d)
        times.append([d]+[sessions[days[i+k-1]] for k in [1,2,5,10]])
    q('create temp table timings as select '+','.join('unnest(?) '+k for k in 'file_day t1 t2 t5 t10'.split()),[list(v) for v in zip(*times)])
    q("""create temp table obs2 as select b.d,b.sid,b.ticker_hint,b.cutoff,b.idx,b.lastupdated,b.post_update,
        b.g_rank,b.eq_rank,b.cg_rank,b.cm_rank,b.anchor,b.first_close,c.*,t.t1,t.t2,t.t5,t.t10,
        c.registry_state='MATCH' and c.daily_state like 'DAY_MATCH_%' day_match,
        c.registry_state='MATCH' and c.daily_state='DAY_MATCH_SAME_VINTAGE' and c.modified<=b.cutoff vintage_by_close,
        least(b.g_rank,b.eq_rank,b.cg_rank,b.cm_rank)<=20 focus20,
        false eligible,'HELD_CLOCK' hold_flag
        from obs b join comp c using(accession) join timings t on c.file_day=t.file_day""")
    check(q("""select count(*),count(distinct (sid,d)),countif(first_close is distinct from t1 or t1>cutoff or accepted>cutoff),
        countif(g_rank<=20),countif(eq_rank<=20),countif(cg_rank<=20),countif(cm_rank<=20)
        from obs2""").fetchone()==(89716,89716,0,2640,2640,2640,2640),'time or rank mismatch')
def summarize(db,tmp):
    q=db.execute
    stats={}
    for k,condition in dict(all_rows='true',gross20='g_rank<=20',equal20='eq_rank<=20',union20='focus20').items():
        cur=q(f"""select count(*) uses_n,count(distinct accession) filings,countif(registry_state='MATCH') registry_equal,
           countif(src is not null) has_index,countif(day_match) matched,count(distinct accession) filter(day_match) matched_filings,
           countif(vintage_by_close) same_vintage,countif(post_update) updated_later,
           countif(t2>cutoff) late2,countif(t5>cutoff) late5,countif(t10>cutoff) late10,
           countif(day_match and t10>cutoff) late10_matched from obs2 where {condition}""")
        stats[k]=dict(zip([a[0] for a in cur.description],cur.fetchone()))
    states=q("""select registry_state,daily_state,count(distinct accession),count(*),count(*) filter(focus20)
       from obs2 group by all order by 1,2""").fetchall()
    csvfile(tmp/'证据分层.csv',[['登记对照','日清单对照','原件','月股','四榜前20去重月股'],*states])
    q("""copy (select accession,cik,file_day,reportperiod,accepted,rechecked,registry_state,daily_state,
         src,pos,modified,count(*) uses_n,count(*) filter(focus20) focus_n,count(*) filter(g_rank<=20) gross20,
         count(*) filter(eq_rank<=20) equal20,count(*) filter(t10>cutoff) late10
         from obs2 group by all order by focus_n desc,file_day,accession) to ? (format csv,header)""",[str(tmp/'逐份年报.csv')])
    q("""copy (select * from obs2 order by d,sid) to ? (format parquet,compression zstd)""",[str(tmp/'时点分层.parquet')])
    for table in ['registry','items','calendars']:
        q('copy (select * from '+table+' order by all) to ? (format parquet,compression zstd)',[str(tmp/(table+'.parquet'))])
    return stats
def run(key):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True)
    dest=OUT/key
    with connect() as db,TemporaryDirectory(dir=OUT) as td:
        tmp=Path(td)/'draft'
        tmp.mkdir()
        pins,doc=start(db,key)
        compare(db,doc)
        stats=summarize(db,tmp)
        result=dict(program=sha(CODE),pins=pins,key=key,files={p.name:sha(p) for p in tmp.iterdir()},
          stats=stats,coverage=doc['stats'],eligible=False,formal=False,returns_read=False,labels_released=False,
          scope='SEC 两次登记对照与公开日清单。相同来源不算两家。文件修改时间仅区分档案版本。延迟按申报日后第2、5、10个交易日收盘分别观察，未模拟重选。无供应商逐条历史到达证明，维持C级。')
        proof=dest/'核对.json'
        write(tmp/proof.name,result)
        if not dest.exists():tmp.rename(dest)
        check(read(proof)==result and all(sha(dest/n)==h for n,h in result['files'].items()),'readback')
        record('05',proof)
        print(str(proof),sha(proof),stats)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run(sys.argv[1])

