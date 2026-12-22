"""Dated SEC and FINRA checks for missing NMS reports. No inferred identity or fill."""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from event_history import tape,ROOT
from terminal_docs_v32 import RAW,verify_doc
from terminal_clauses_v32 import compact,clean
from settlement_index_check import PACKAGE,filings
from sec_snapshot import RECEIPT
from returns_v40 import M,guard,check,read,sha,now,write,external_output_lock
from breadth_v40 import rows,X
from jump_otc_v40 import OUT as OTC
from jump_volume_v40 import OUT as J

CODE=Path(__file__).resolve()
OUT=X/('身份与交易时点-'+sha(CODE)[:12])
def records(limit):
    pins={}
    for folder,h in [(J,'2b3aa7bafb76edaf3c302d7608573c3590e579e0b21ecdeeacdd9e38f2b8075b'),
          (OTC,'9493cb135565a720ae3e8898780f59759fbde1fe93a112d622057704ecb4401a')]:
        p=folder/'复验.json'
        check(sha(p)==h and all(sha(folder/k)==v for k,v in read(p)['files'].items()),'issue list')
        pins[str(p)]=h
    cases=[r for r in rows(J/'逐股成交线索.csv') if r['both']=='False']
    check(len(cases)==7,'scope')
    points=[]
    budget=[limit]
    for r in cases:
        sym=r['ticker']
        check('2015-01-01'<=r['d']<r['lock_day']<r['en']<r['ex']<='2020-12-31','timing')
        for clock in ['d','lock_day','en','ex']:
            dt=r[clock]
            for feed in ['FORF','CNMS' if dt>='2018-08-01' else 'FNSQ']:
                result=tape(dt,feed,budget)
                check(result is not None,'no original')
                meta,data=result
                path=Path(meta['source']['path'])
                pins[str(path)]=meta['source']['sha256']
                pins[str(path.with_suffix('.json'))]=meta['meta']
                item=data.get(sym)
                hits=[(i,v[4]) for i,txt in enumerate(path.read_text().splitlines()[1:-1],2)
                    if (v:=txt.split('|'))[1]==sym and v[0]==dt.replace('-','')]
                check(hits==([(item['line'],item['raw'][4])] if item else []),'volume')
                points.append([sym,r['sid'],r['d'],clock,dt,feed,path.name,item['line'] if item else None,
                         item['raw'][4] if item else None,bool(item and item['positive'])])
    return pins,points

DOCS=[
 ('HEIIQ','351298/000095013707018601/c22356e25.htm','25','governing the voluntary withdrawal','4dc3dbddc790cee69f4ba1ec186b3b3b9e424e4be14c3ccd73a0b8c060698c68'),
 ('HEIIQ','351298/000095013707018307/c22181e8vk.htm','8-K','last full day of trading of its common stock on nasdaq capital market','41e330491d083d53afc0363f3d685fa1b07e294108bb14501d9237e60f22ff07'),
 ('AGRX','1261249/000110465919056670/a19-17599_110q.htm','10-Q','agrx the nasdaq capital market','a207f2adc420e67e062a04a997082814521529c833a2f21838a6c78d62e310b2'),
 ('AGRX','1261249/000110465919058371/a19-21579_18k.htm','8-K','which occurred on october 30, 2019','f343b129d37bd3335851cec5e18256fb65c9804746724bcf4a29bc36ea90f6b5'),
 ('GXXM','1681556/000112178118000014/gex10k123117a.htm','10-K','nasdaq global select market, under the symbol gxxm','0d469ec723d78b819d36e6c6f3d349d99c85674142247fe16dda7eeb3ca69890'),
 ('GXXM','1681556/000149315219005281/form10-k.htm','10-K','otcqb market, under the symbol gxxm','2f274fb6c396ef2f3199e56652c41612b836b243d66251e508c2e1e43972012a')]

def filings_at_cutoff(db,pins,td):
    from sec_snapshot import verify
    from returns_v40 import inputs
    pins.update(inputs(db))
    db.fetchall()
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','snapshot')
    pins[str(RECEIPT)]=sha(RECEIPT)
    cases=[r for r in rows(J/'逐股成交线索.csv') if r['both']=='False']
    q=db.execute
    q('create temp table moments(ticker varchar,sid varchar,d date)')
    db.executemany('insert into moments values(?,?,?)',[(r['ticker'],r['sid'],r['d']) for r in cases])
    q("""create temp table watch as select m.*,w.cutoff,en,ex,t.secfilings from moments m join pool p
          using(ticker,sid,d) join w using(lane,d,en,ex)
          join tickers t on t.ticker=m.ticker and m.sid='SHARADAR:'||t.permaticker
          where p.lane='short' and down_r<=20 and t."table"='stocks'""")
    check(q("select count(*),count(distinct(sid,d)) from watch").fetchall()==[(7,7)],'signals')
    docs=[]
    with ZipFile(PACKAGE) as z:
        for symbol,rel,form,term,h in DOCS:
            cik,acc,file=rel.split('/')
            [rec]=[r for r in filings(z,cik.zfill(10),form) if r[0].replace('-','')==acc]
            path=RAW/rel
            info=verify_doc(rel)
            check(rec[6]==file and rec[1]==form and info['sha256']==h and
               term in compact(clean(path.read_text(errors='replace'))),'filing evidence')
            pins[str(path)]=h
            pins[str(path.with_suffix('.htm.json'))]=info['receipt']
            docs.append((symbol,cik.zfill(10),form,rec[0],rec[5],term,'https://www.sec.gov/Archives/edgar/data/'+rel))
    q("create temp table filings0(ticker varchar,cik varchar,form varchar,acc varchar,accepted timestamptz,phrase varchar,url varchar)")
    db.executemany('insert into filings0 values(?,?,?,?,?,?,?)',docs)
    q("""create temp table context0 as select w.ticker,sid,d,cutoff,en,ex,cik,form,acc,accepted,
       accepted<=cutoff known_at_lock,phrase,url from watch w join filings0 using(ticker)
       where ends_with(w.secfilings,cik)""")
    check(q('select count(*) from context0').fetchall()==[(14,)],'filing links')
    q("copy (select * from context0 order by d,accepted) to ? (header,format csv)",[str(td/'申报与锁定时间.csv')])

if __name__=='__main__':
    from returns_v40 import connect
    guard(OUT)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins,points=records(0)
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                filings_at_cutoff(db,pins,td)
                with (td/'四时点成交报送.csv').open('w',newline='') as f:
                    w=csv.writer(f)
                    w.writerow('ticker sid signal stage date feed file line volume positive'.split())
                    w.writerows(points)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,formal=False,grade='C',
                     note='按信号、锁定、进入、退出四时点核对监管报送。只有受理时间不晚于锁定时点的文件能作为当时证据。成交报送不等同开盘价或正式上市资格。未替换冻结席位。',
                     files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/f)==v for f,v in doc['files'].items()) and
              all(sha(Path(p))==h for p,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'))

