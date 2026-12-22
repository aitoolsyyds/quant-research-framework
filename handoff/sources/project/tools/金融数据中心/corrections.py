"""Apply field-specific evidence to an isolated overlay. Never edit source partitions."""
from issuer_basis import *
from center import V
import csv,zipfile
def correct():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    screen=read(Q/'Q08_price_basis.json')
    check(sha(Path(ref['path']))==ref['sha256']==screen['catalog'],'catalog')
    records=[]
    for yr in (2018,2019):
        r,s=public(f'ESBK{yr}.pdf',f'https://www.annualreports.com/HostedData/AnnualReportArchive/e/NASDAQ_ESBK_{yr}.pdf')
        check('5% stock dividend paid on June 15, 2018' in s,'Elmira disclosure')
        records.append(r)
    r,s=fetch('1311596/000119312515177372/d922598d8k.htm')
    term='$10.62 (which price is equal to the closing price of Regado’s common stock on April 30, 2015, as adjusted by the 9-for-1 reverse split'
    check(term in s and 'one new share for every nine shares outstanding' in s,'issuer')
    evidence=read(Q/'Q03_intervals.json')
    check(sha(Path(evidence['file']))==evidence['sha256'] and evidence['catalog']==ref['sha256'],'identity')
    alerts=Q/'stocks_basis_alerts.parquet'
    check(sha(alerts)==screen['results']['stocks']['files'][str(alerts)],'alerts')
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("set search_path='src.candidate,main'")
        idrow,=q("""select permaticker,historical_symbol from read_parquet(?) where ticker='TBRA' and product='stocks'
            and valid_from<='2015-04-30' and end_exclusive>'2015-04-30'""",[evidence['file']]).fetchall()
        check(idrow[1]=='RGDO','alias')
        check(q("""select count(*) from tickers where "table"='stocks' and ticker='TBRA' and permaticker=? and ends_with(secfilings,'1311596')""",[idrow[0]]).fetchone()[0]==1,'issuer')
        check(q("""select date,value from actions where ticker='TBRA' and action='split'""").fetchall()==[('2015-05-05','0.11111')],'split')
        row,=q("""select close,closeunadj from stocks where ticker='TBRA' and date='2015-04-30'""").fetchall()
        adjusted=D(term.split()[0][1:])
        check(D(row[0])==D(row[1])==adjusted,'record changed')
        corrected=adjusted/D(9)
        check(corrected*9==adjusted and corrected==corrected.quantize(D('0.01')),'precision')
        es=q("""select count(*),countif(abs(px-raw)<=0.0005),countif(abs(factor-1.05)<1e-10)
            from read_parquet(?) where ticker='ESBK' and date between '2015-01-01' and '2018-06-06'""",[str(alerts)]).fetchone()
        check(es[0]==es[1]==es[2] and es[0]>0,'ESBK basis')
        print('ESBK',es,flush=True)
    archive=Path(read(M/'冻结任务.json')['stocks']['path'])
    digest=read(M/'当前执行状态.json')['tables']['stocks']['hash']
    check(sha(archive)==digest,'archive drift')
    with zipfile.ZipFile(archive) as z,z.open(z.namelist()[0]) as stream:
        fields=next(csv.reader([stream.readline().decode('utf-8-sig')]))
        original=[]
        for line in stream:
            if b'TBRA' in line and b'2015-04-30' in line:
                x=dict(zip(fields,next(csv.reader([line.decode()]))))
                if (x['ticker'],x['date'])==('TBRA','2015-04-30'):original.append((x['close'],x['closeunadj']))
        check(original==[row],'original source')
    entry=dict(dataset='stocks',snapshot=V,permaticker=idrow[0],ticker='TBRA',historical_symbol='RGDO',date='2015-04-30',
        field='closeunadj',unit='USD/share',old=row[1],new=str(corrected),evidence=r,anchor=term,
        reason='Issuer identifies reported 10.62 as post-consolidation equivalent for nine old shares.',source_sha256=digest,
        affected=['unadjusted price','raw returns','market capitalization','split diagnostics'],review='PENDING_INDEPENDENT',published=False)
    out=Q/'corrections'
    guard(out)
    out.mkdir(exist_ok=True)
    p=out/'TBRA_2015-04-30_closeunadj.json'
    if not p.exists():write(p,entry)
    check(read(p)==entry,'overlay drift')
    write(Q/'Q21_symbol_changes.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',overlay=str(p),sha256=sha(p),elmira_sources=records,elmira_affected=es[0],scope='Stock dividend disclosure supports ratio only. No ESBK replacement. No automatic change to adjacent TBRA rows.'))
    print(entry['old'],entry['new'],entry['review'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'更正.lock'):correct()
