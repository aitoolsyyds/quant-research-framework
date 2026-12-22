"""Cache public issuer filings and trace event-date exceptions to the snapshot."""
from center import O,M,guard,sha,read,write,now,check,external_output_lock
from quality import Q
from review_amounts import clean
from urllib.request import Request,urlopen
from pathlib import Path
import re,time,os
sources=[
'318996/000031899617000005/keg10-k12312016.htm',
'318996/000119312516794624/d313262dex991.htm',
'1112263/000089161802001448/f80221ex99-1.txt',
'1112263/000095013404013940/f96626dedef14a.htm']
def fetch(rel):
    check(re.fullmatch(r'\d+/\d{18}/[\w.-]+\.(htm|txt)',rel),'SEC path')
    p=O/'01_原始数据源/SEC/原始申报文件'/rel
    url='https://www.sec.gov/Archives/edgar/data/'+rel
    guard(p)
    p.parent.mkdir(parents=True,exist_ok=True)
    receipt=p.with_suffix(p.suffix+'.json')
    if not p.exists():
        time.sleep(.5)
        with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=35) as r:
            b=r.read(30000000)
            small_exhibit=(0<len(b)<=2000 and rel.endswith('.htm') and (b'</html>' in b.lower() or b'</text>\n</document>' in b.lower()) and
                rel.split('/')[-1].encode().lower() in b.lower() and re.search(rb'EX-\d+',b,re.I) and b'<img' in b.lower())
            check(r.status==200 and (2000<len(b)<30000000 or small_exhibit) and r.geturl()==url and b'Request Rate Threshold' not in b and b'Undeclared Automated Tool' not in b,'SEC response')
            if r.headers.get('Content-Length'):check(len(b)==int(r.headers['Content-Length']),'truncated')
        tmp=p.with_suffix('.part')
        with tmp.open('wb') as f:
            f.write(b);f.flush();os.fsync(f.fileno())
        write(receipt,dict(url=url,at=now(),sha256=sha(tmp),bytes=len(b)))
        tmp.replace(p)
    rec=read(receipt)
    check(rec['url']==url and sha(p)==rec['sha256'],'filing drift')
    return rec,clean(p.read_bytes().decode('utf8','replace'))
def audit():
    from normalize import connect
    ref=read(O/'05_检索与数据接口/候选目录.json')
    previous=read(Q/'Q03_intervals.json')
    check(sha(Path(ref['path']))==ref['sha256']==previous['catalog'] and sha(Path(previous['file']))==previous['sha256'],'snapshot')
    anchors=[
        ['Successor Company was listed on the New York Stock Exchange','NYSE”) on December 16, 2016','cancellation and discharge of the Predecessor Company’s common stock','815,887 shares','919,004 warrants','NYSE under the symbol “KEG.'],
        ['expected to commence on December 16, 2016, under the ticker symbol “KEG”'],
        ['March 26, 2002','Western Multiplex Corporation (Nasdaq: WMUX)','former Proxim, Inc. common stock will cease trading','PROXd'],
        ['five trading days following the Merger','“PROXd” and then began trading under the symbol “PROX.”']]
    docs=[]
    for rel,terms in zip(sources,anchors):
        rec,body=fetch(rel)
        check(all(t in body for t in terms),'anchor mismatch '+rel)
        docs.append(dict(**rec,anchors=[dict(text=t,position=body.index(t)) for t in terms]))
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q(f"""create temp table hist as select * from read_parquet('{previous['file']}')""")
        q("""create temp table effects as select b.ticker,b.date,h.permaticker,h.historical_symbol,h.venue_hint,
            case when b.ticker='PROXQ' and b.date='2002-03-26' then 'WMUX'
                 when b.ticker='PROXQ' then 'PROXd' else 'KEG' end proposed_symbol,
            case when b.ticker='KEGX' then 'NYSE' else 'NASDAQ' end proposed_venue,
            case when b.ticker='KEGX' then 'SUCCESSOR_EQUITY' else 'MERGER_ALIAS' end reason,
            'HOLD' eligibility
            from src.candidate.stocks b join hist h on h.product='stocks' and h.ticker=b.ticker
            and b.date>=h.valid_from and b.date<h.end_exclusive
            where (b.ticker='PROXQ' and b.date between '2002-03-26' and '2002-04-03')
            or (b.ticker='KEGX' and b.date>='2016-12-16' and b.date<'2017-03-03')""")
        check([r[0] for r in q("select date from effects where proposed_symbol='PROXd' order by 1").fetchall()]==['2002-03-27','2002-03-28','2002-04-01','2002-04-02','2002-04-03'],'sessions')
        check(q("select count(*) from effects where proposed_symbol='WMUX'").fetchone()==(1,),'merger')
        check(q("select value from src.candidate.actions where ticker='KEGX' and date='2016-12-16' and action='split'").fetchall()==[('0.005',)],'split drift')
        counts=q("select ticker,historical_symbol,proposed_symbol,count(*),min(date),max(date) from effects group by all order by 1,3").fetchall()
        out=Q/'issuer_identity_review.parquet'
        tmp=out.with_suffix('.part')
        guard(out)
        q(f"copy (select * from effects order by ticker,date) to '{tmp}' (format parquet)")
        for a,b in [('effects',f"read_parquet('{tmp}')"),(f"read_parquet('{tmp}')",'effects')]:
            check(not q(f'select * from {a} except all select * from {b}').fetchone(),'roundtrip')
        tmp.replace(out)
    report=dict(at=now(),catalog=ref['sha256'],status='PARTIAL',documents=docs,intervals_hash=previous['sha256'],file=str(out),sha256=sha(out),counts=counts,
        limitations=['PROXd five sessions inferred from observed dates. Confirm day-level exchange record before release.',
        'KEGX predecessor equity canceled. Block ordinary split treatment across 2016-12-16 pending stock and warrant consideration. Venue persistence after first day requires review.'],
        published=False)
    for name in ('Q03_issuer','Q04_issuer','Q08_issuer','Q09_issuer'):
        write(Q/(name+'.json'),report if name=='Q03_issuer' else dict(catalog=ref['sha256'],status='PARTIAL',reference='Q03_issuer.json',sha256=sha(Q/'Q03_issuer.json')))
    print(counts)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):audit()
