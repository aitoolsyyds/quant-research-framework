from filing_history import *
from normalize import connect
from decimal import Decimal as D
import subprocess
def public(name,url):
    dst=O/'01_原始数据源'/('交易所官方数据' if 'nasdaqtrader' in url else '其他已授权验证来源')/name
    guard(dst)
    dst.parent.mkdir(parents=True,exist_ok=True)
    info=dst.with_suffix('.json')
    if not dst.exists():
        with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=25) as r:
            data=r.read(15000000)
            check(r.geturl()==url and r.status==200 and 5000<len(data)<15000000,'document')
        tmp=dst.with_suffix('.part')
        tmp.write_bytes(data)
        write(info,dict(url=url,path=str(dst),sha256=sha(tmp),at=now()))
        tmp.replace(dst)
    record=read(info)
    check(record['url']==url and record['sha256']==sha(dst),'source changed')
    if dst.suffix=='.pdf':
        body=' '.join(subprocess.check_output(['/opt/homebrew/bin/pdftotext',str(dst),'-'],text=True).split())
    else:body=clean(dst.read_text(errors='replace'))
    return record,body
def originals():
    return [public('ETA2014-24.html','https://www.nasdaqtrader.com/TraderNews.aspx?id=ETA2014-24'),
        public('TOWN2012.html','https://investor.townebank.com/news/news-details/2013/TowneBank-Reports-Record-Annual-Earnings/default.aspx'),
        public('TOWN2007.pdf','https://www.annualreports.com/HostedData/AnnualReportArchive/t/NASDAQ_TOWN_2007.pdf'),
        fetch('69891/000095014408001694/g12152e10vq.htm'),fetch('1288776/000128877615000008/goog2014123110-k.htm')]
def audit():
    ref=read(O/'05_检索与数据接口/候选目录.json')
    basis=read(Q/'Q08_price_basis.json')
    check(sha(Path(ref['path']))==ref['sha256']==basis['catalog'],'snapshot')
    docs=originals()
    anchors=[['GOOCV - Class C shares when issued','Class A shares will have a symbol change from GOOG to GOOGL','EX date of April 3, 2014'],
             ['3% common stock dividend paid June 12, 2012'],
             ['3% stock dividend distributed on September 16, 2005'],
             ['20% stock dividend to shareholders of record on June 4, 2007','June 22, 2007'],
             ['under the symbol "GOOGL" since April 3, 2014']]
    evidence=[]
    for (r,s),terms in zip(docs,anchors):
        check(all(t in s for t in terms),r['url'])
        evidence.append(dict(**r,anchors=terms))
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        for table,details in basis['results'].items():
            path=Q/(table+'_basis_alerts.parquet')
            check(sha(path)==details['files'][str(path)],'price basis drift')
            q(f"""create temp view {table}_alerts as select * from read_parquet('{path}')""")
        q("""create temp table exposure as select *,case when date<'2014-01-01' then 'EARLY'
            when date<'2015-01-01' then '2014_BUFFER' when date<'2026-01-01' then '2015_2025'
            else 'LATER' end period from (select 'stocks' dataset,* from stocks_alerts union all select 'funds',* from funds_alerts)""")
        periods=q('select dataset,period,count(*),count(distinct ticker),countif(state=\'ABOVE_ONE_PERCENT\') from exposure group by all order by 1,2').fetchall()
        check(sum(r[2] for r in periods)==sum(sum(x['comparison'].values()) for x in basis['results'].values()),'exposure')
        q("""create temp table review as with a as (
          select *,case when ticker='FIZZ' then 1.20 when ticker='TOWN' and date<'2005-08-24' then 1.0609
          when ticker='TOWN' then 1.03 end as omitted_multiplier from exposure
          where ticker in ('TOWN','FIZZ','GOOGL') and dataset='stocks')
          select *,abs(px*factor/omitted_multiplier-raw)<=0.0005*(1+factor/omitted_multiplier)+abs(raw)*1e-12 as omission_consistent,
          case when ticker='GOOGL' then 'CLASS_DISTRIBUTION' else 'STOCK_DIVIDEND_REVIEW' end reason from a""")
        cases=q("""select ticker,period,omitted_multiplier::varchar,count(*),countif(omission_consistent),
          countif(comparison='RECONSTRUCTION_ONLY'),countif(comparison='VENDOR_ONLY') from review group by all order by 1,2,3""").fetchall()
        check(q("select count(*) from review where ticker<>'GOOGL' and omission_consistent is not true").fetchone()[0]==0,'unexplained')
        transitions=q("""select ticker,date,closeunadj,case when ticker='GOOGL' then 'GOOG' else 'GOOCV' end exchange_code,
          case when ticker='GOOGL' then 'A_REGULAR_WITH_RIGHTS' else 'C_WHEN_ISSUED' end issue_type
          from src.candidate.stocks where ticker in ('GOOGL','GOOG') and date between '2014-03-27' and '2014-04-02' order by date,ticker""").fetchall()
        check(len(transitions)==10 and len(set((x[1],x[3]) for x in transitions))==10,'class mapping')
        path=Q/'issuer_price_review.parquet'
        guard(path)
        tmp=path.with_suffix('.part')
        q(f"copy (select * from review order by ticker,date) to '{tmp}' (format parquet)")
        for a,b in [('review',f"read_parquet('{tmp}')"),(f"read_parquet('{tmp}')",'review')]:
            check(not q(f'select * from {a} except all select * from {b}').fetchone(),'readback')
        tmp.replace(path)
    write(Q/'Q08_issuer_basis.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',source=sha(Q/'Q08_price_basis.json'),
        documents=evidence,file=str(path),sha256=sha(path),columns=['symbol','period','omitted_multiplier','rows','omission_consistent','reconstructed_only','vendor_only'],cases=cases,
        google_transition=transitions,limits='Symbol mapping candidates only. GOOCV is not regular-way. Ex-dates for FIZZ/TOWN need exchange confirmation. Google dollar adjustment not proven.'))
    write(Q/'Q21_price_scope.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',source=sha(Q/'Q08_price_basis.json'),columns=['dataset','period','rows','symbols','large_deviations'],periods=periods,scope='All markets by quote date only. 2014 is a candidate warmup buffer. Not a historical universe or a usage approval.'))
    print(periods,cases)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'跨表.lock'):audit()
