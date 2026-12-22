"""Verify complete receipt projections from the actual two archive pairs and SEC daily bytes."""
import csv,io,gzip
from zipfile import ZipFile
from collections import Counter,defaultdict
from datetime import date
from zoneinfo import ZoneInfo
from email.utils import parsedate_to_datetime
from receipt_bounds_v321 import *
from daily_indexes import path,receipt
from trial_v32 import task_check
from delivery_scope_v321 import feed
AUDIT=Path(__file__).resolve()
DEST=OUT/('原包复核-'+sha(AUDIT)[:12])
PROOF=DEST/'核对.json'
def original(db,version):
    q=db.execute
    def source(k):return B/'raw'/(k+'.zip') if version=='old' else Path(read(SNAP)[k]['path'])
    ids={}
    with ZipFile(source('tickers')) as z,z.open('tickers.csv') as fp:
        for r in csv.DictReader(io.TextIOWrapper(fp,encoding='utf-8-sig',newline='')):
            if r['table']!='fundamentals':continue
            check(r['ticker'] not in ids,'duplicate identity')
            u=r['secfilings'].partition('CIK=')[2]
            ids[r['ticker']]=('SHARADAR:'+r['permaticker'],u if u.isdigit() else '',r['exchange'],r['category'],r['currency'])
    columns='ticker dimension date reportperiod gp assets lastupdated fiscalperiod'.split()
    records=[]
    with ZipFile(source('fundamentals')) as z,z.open('fundamentals.csv') as fp:
        reader=csv.reader(io.TextIOWrapper(fp,encoding='utf-8-sig',newline=''),strict=True)
        h=next(reader)
        fields=[h.index(k) for k in columns]
        for i,r in enumerate(reader,1):
            if r[fields[1]]!='ARY' and not (r[fields[1]]=='ARQ' and '2026-11-01'<=r[fields[2]]<='2026-12-11'):continue
            check(len(r)==len(h),'row')
            rec=tuple(r[n] for n in fields)
            records.append(rec+ids.get(rec[0],(None,)*5)+(i+1,))
    check(i=={'old':3240442,'new':3245355}[version],'zip row count')
    print(version,i,len(records),flush=True)
    cols='code dimension file_day reportperiod gp assets lastupdated fiscalperiod sid cik exchange category currency zip_row'.split()
    q('create temp table raw_'+version+' as select '+','.join('unnest(?) '+k for k in cols),[list(t) for t in zip(*records)])
    std=version+'_f'
    fields=','.join(cols[:-1])
    for a,b in [(std,'raw_'+version),('raw_'+version,std)]:
        check(not q(f'select {fields} from {a} except all select {fields} from {b} limit 1').fetchall(),'zip vs parquet '+version)
    return [i,len(records)]
def verify_index(db):
    q=db.execute
    keylist={v[0] for v in q("select adsh from req").fetchall()}
    log=read(ROOT/'覆盖-0c5fa3c2740ec330.json')
    recs=[]
    for d,(state,k) in log['days'].items():
        check(check_file(k)==log['files'][k] and state=='ARCHIVED','digest')
        raw=path(k).read_bytes()
        if k.endswith('.gz'):raw=gzip.decompress(raw)
        for pos,l in enumerate(raw.decode('latin1').split('\n'),1):
            if not l[0:1].isdecimal():continue
            who,_,form,day,link=l.strip().split('|')
            if Path(link).stem in keylist:recs.append((d,pos,who.zfill(10),form,day,Path(link).stem,Path(link).parent.name.zfill(10)))
    check(Counter(recs)==Counter(q('select * from matches').fetchall()),'daily rows')
    seen=Counter(r[5] for r in recs)
    same={(r[5],r[2],r[3],r[0]) for r in recs if r[2]==r[6] and r[4]==r[0].replace('-','') and seen[r[5]]==1}
    with gzip.open(CAL,'rt') as f:cal={r['session_date']:datetime.fromisoformat(r['close']) for r in csv.DictReader(f)}
    due={(d,k):sorted(t for n,t in cal.items() if n>d)[k-1] for d in log['days'] for k in [2,5,10]}
    result=q("""select file_day,lag_n,deadline,adsh,cik,form,link_state,modified,arrived,timing,eligible,batch
             from bounds""").fetchall()
    check(len(result)==12573,'scope')
    for d,k,t,a,c,form,state,m,arr,flag,eligible,b in result:
        check(t==due[d,k] and not eligible,'market close')
        if state=='EXACT':
            source=log['days'][d][1]
            check((a,c,form,d) in same and parsedate_to_datetime(read(receipt(source))['modified'])==m,'original list')
            check((max(m,arr)<=t)==(flag=='OBSERVED_BY_DEADLINE'),'time')
    return len(recs)
def run():
    guard(OUT,5<<30)
    with connect() as db,TemporaryDirectory(dir=OUT) as t:
        tmp=Path(t)/'draft'
        tmp.mkdir()
        pins,times=archive(db)
        db.fetchall()
        bind(RESULT,'fafeaab0c3598806efd3c1044b20591f866517c4a294ba163c73cf1f66e0f052',pins)
        report=read(RESULT)
        check(report['times']==times and not report['formal'] and not report['returns_read'],'state')
        for k,n in [('bounds','交付时点'),('joined','申报与收件并集'),('matches','日清单定位')]:
            f=OUT/(n+'.parquet')
            db.read_parquet(bind(f,report['files'][f.name],pins)).create_view(k)
        stats={k:original(db,k) for k in ('old','new')}
        q=db.execute
        for k in ('old','new'):
            check(not q(f"""select 1 from (select * from raw_{k} where file_day>='2026-11-01') r
               full join (select * from joined where {k}_code is not null) j on r.code=j.{k}_code and
               r.dimension=j.dimension and r.reportperiod=j.reportperiod and r.file_day=j.file_day
               where r.code is null or j.{k}_code is null or (r.sid,r.cik,r.gp,r.assets) is distinct from
               (j.sid,j.cik,j.{k}_gp,j.{k}_assets) limit 1""").fetchall(),'joined '+k)
            q(f"copy (select * from raw_{k} order by zip_row) to ? (format parquet,compression zstd)",[str(tmp/(k+'.parquet'))])
        stats['matches']=verify_index(db)
        q("set timezone='America/New_York'")
        q("""create temp table late as select b.*,n.zip_row,?::timestamptz old_at,
           (select count(*) from old_fundamentals a left join old_id i using(ticker)
             where (a.ticker=b.new_code or i.sid=b.sid or i.cik=b.cik) and
             a.reportperiod=b.reportperiod and a.dimension=b.dimension) possible_previous
           from bounds b join raw_new n on n.code=b.new_code and n.file_day=b.file_day and n.reportperiod=b.reportperiod
             and n.dimension=b.dimension where b.version_state='NEW_ONLY' and b.file_day<'2026-11-30'""",
             [datetime.fromisoformat(times['old_fundamentals'])])
        stats['missing_by_old']=[list(r) for r in q("""select lag_n,count(*),countif(link_state='EXACT' and deadline<old_at and possible_previous=0),
           countif(link_state='EXACT' and deadline<old_at and possible_previous=0 and nasdaq_hint and has_inputs)
           from late group by 1 order by 1""").fetchall()]
        q("""copy (select new_code,sid,cik,adsh,dimension,reportperiod,file_day,lag_n,deadline,old_at,arrived,
           link_state,possible_previous,zip_row,new_updated,has_inputs,nasdaq_hint from late order by file_day,lag_n)
           to ? (format csv,header)""",[str(tmp/'早期申报后批出现.csv')])
        save(tmp,DEST,AUDIT,pins,times,stats,'两个ZIP顺读至末尾，按解析记录号含表头定位。对全部ARY和近期ARQ与标准化双向对照。旧包未见不推断供应商首次交付或服务质量，身份及金额仍按原限制。')
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()

