"""Check discrepant SEC editions and verify original and delayed ranks independently."""
from ary_clock_v321 import *
from daily_indexes import quarter
from datetime import date,datetime,timedelta
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo
from fractions import Fraction
import gzip
from itertools import groupby
FILE0=Path(__file__).resolve()
KEY='d0e22232ad54eb42'
P=OUT/KEY
S=P/'延迟复排-53004a444212'
EXTRA=['2016/QTR1/master.20160301.idx','2020/QTR3/master.20200731.idx']
def check_days(db,pins):
    q=db.execute
    q("set timezone='America/New_York'")
    rows=q("""select accession,cik,file_day,accepted,ticker_hint,min(cutoff),count(*),countif(focus20)
       from obs where daily_state in ('DAILY_KEY_REVIEW','NOT_IN_INDEX') group by all order by file_day,accession""").fetchall()
    check(len(rows)==7 and sum(x[6] for x in rows)==72,'expected exceptions')
    editions=defaultdict(list)
    files={d:n for d,n in q("""select distinct edition,src from headers where edition in
        (select edition from hits where adsh in (select accession from obs where not day_match))""").fetchall()}
    for n in EXTRA:files[datetime.strptime(n.split('.')[1],'%Y%m%d').date().isoformat()]=n
    for d,k in sorted(files.items()):
        check(k.startswith(quarter(d)+'/master.'+d.replace('-','')+'.idx'),'edition')
        pins[str(receipt(k))]=check_file(k)
        pins[str(path(k))]=read(receipt(k))['sha256']
        raw=path(k).read_bytes()
        if k.endswith('.gz'):raw=gzip.decompress(raw)
        day=re.search(rb'Last Data Received:\s*([A-Za-z]+ +\d+, \d+)',raw)
        check(day and datetime.strptime(day[1].decode(),'%b %d, %Y').date().isoformat()==d,'heading')
        for i,line in enumerate(raw.decode('latin1').split('\n'),1):
            if not line[:1].isdigit():continue
            cik,_,form,filed,url=line.strip().split('|')
            acc=Path(url).stem
            if acc in {x[0] for x in rows}:
                check(form=='10-K' and int(cik)==int(Path(url).parent.name),'owner')
                editions[acc].append((d,k,i,cik.zfill(10),filed))
    out=[]
    cal=roster()[0]
    for a,c,f,t,ticker,cut,n,top in rows:
        hits=sorted(editions[a])
        check(hits and all(h[3]==c and h[0]>f for h in hits),'identity')
        first=hits[0][0]
        last=hits[-1][0]
        conservative=max(last,t.date().isoformat(),max(datetime.strptime(h[4],'%Y%m%d').date().isoformat() for h in hits))
        after=cal[sorted(x for x in cal if x>conservative)[9]]
        check(after<=cut and top==0,'clock impact')
        for d,k,i,_,filed in hits:out.append([ticker,c,a,f,t.isoformat(),d,filed,k,i,first,last,after.isoformat(),cut.isoformat(),n,top])
    return out
def stress(db):
    q=db.execute
    blocks=q("select lag_n,d,sid,reason,g_rank,eq_rank,g,eq,gp,assets,m_pct,cm,cg from repeat0 order by lag_n,d,sid").fetchall()
    check(len(blocks)==35094,'all affected rows')
    stats={}
    def score(x):
        ordered=sorted(x,key=x.get)
        out={}
        for _,it in groupby(ordered,key=x.get):
            group=list(it)
            z=2*len(out)+1+len(group)
            for a in group:out[a]=z
        return out
    def rank(x):return {s:i for i,s in enumerate(sorted(x,key=lambda s:(-x[s],s)),1)}
    for (lag,d),items in groupby(blocks,key=lambda r:r[:2]):
        lines=list(items)
        kept=[r for r in lines if r[3]=='KEEP']
        g={r[2]:Fraction(int(r[8]),int(r[9])) for r in kept}
        cm=score({r[2]:r[10] for r in kept if r[10] is not None})
        cg=score({s:g[s] for s in cm})
        ranks=[rank(x) for x in (g,{s:cm[s]+cg[s] for s in cm},cm,cg)]
        check(all((r[6],r[7],r[11],r[12])==tuple(p.get(r[2]) for p in ranks) for r in lines),'independent')
        check(all((r[i] or 21)>20 and (r[j] or 21)>20 or r[i]==r[j] for i,j in [(4,6),(5,7)] for r in lines),'top20')
        stat=stats.setdefault(str(lag),[0,0,0,0])
        stat[0]+=1
        stat[1]+=sum(r[3]=='DELAY' for r in lines)
        stat[2]+=sum(r[4]!=r[6] for r in lines)
        stat[3]+=sum(r[5]!=r[7] for r in lines)
    for lag in [2,5,10]:
        check(not q(f"""select 1 from obs a full join (select * from repeat0 where lag_n={lag} and reason='DELAY') r using(sid,d)
              where (coalesce(a.t{lag}>a.cutoff,false))<>(r.lag_n is not null) limit 1""").fetchall(),'delay')
    return stats
def run():
    guard(P,3<<30)
    pins={}
    dest=S/('日期追溯-'+sha(FILE0)[:12])
    with connect() as db,TemporaryDirectory(dir=S) as t:
        from ary_publication_days_v321 import attach
        pins.update(attach(db))
        for r,h in [(P/'核对.json','1b1c895c657b2f3b4107a5a0d60d1cab5f5dce9144f0751c7585df7642cb6541'),
           (S/'核对.json','8c6912969a851fe71fb9f48b24d4f0e70cfec13993dd7b4b0c7faf0903b01d58'),
           (P/'独立复核-67203bd7c790.json','8efdf33785f576e9e492be1f384d8bc6932a5bfc2e6fd47f98d2bbbc29fbe466')]:
            bind(r,h,pins)
            for n,v in read(r).get('files',{}).items():bind(r.parent/n,v,pins)
        bind(CAL,CALHASH,pins)
        for n,f in [('obs',P/'时点分层'),('headers',P/'calendars'),('hits',P/'items'),('repeat0',S/'受影响全榜')]:
            db.read_parquet(str(f)+'.parquet').create_view(n)
        rows=check_days(db,pins)
        info=stress(db)
        tmp=Path(t)/'stage'
        tmp.mkdir()
        table=tmp/'七份申报日期.csv'
        csvfile(table,['代码线索 CIK 申报号 登记日 接收时间纽约 清单日期 清单标注日期 文件 行号 已查最早清单 已查最晚清单 保守推迟十日 首次采用截止 月股记录数 前20数'.split()]+rows)
        doc=dict(program=sha(FILE0),pins=pins,files={table.name:sha(table)},stress=info,records=72,filings=7,
          same_top20=True,formal=False,returns_read=False,labels_released=False,scope='同一原件在较晚日清单中出现。逐行保留重复和日期差异，不证明首次可用或真实送达。按相同申报号去重计使用数，不可直接累计多行。仅核年报毛利和等权榜席位。')
        r=dest/'复核.json'
        write(tmp/r.name,doc)
        if not dest.exists():tmp.rename(dest)
        check(read(r)==doc and sha(dest/table.name)==doc['files'][table.name],'readback')
        record('05',r)
        print(dest.name,sha(r),info,len(rows))
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()

