"""Reconstruct HEICO split factors using issuer dates, independent of adjusted price."""
from filing_history import *
from normalize import connect
from decimal import Decimal as D
def run():
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog')
    docs=[]
    for path,terms in [
        ('000004661912000009/hei1031201210k.htm',['$1.14 per share','December 6, 2012, a $1.00 increase','one payment','December 17, 2012']),
        ('000004661913000008/heicoforms-3asr.htm',['In December 2012, we paid',' $2.14 per share cash dividend on both classes','regular semi-annual $.06']),
        ('000004661913000017/hei1031201310k.htm',['5-for-4 stock split on both classes','October 23, 2013']),
        ('000004661918000117/R9.htm',['5-for-4 stock split on both classes','June 28, 2018, January 18, 2018 and April 19, 2017'])]:
        rec,s=fetch('46619/'+path)
        check(all(t in s for t in terms),path)
        docs.append(dict(**rec,terms=terms))
    days=['2013-10-23','2017-04-19','2018-01-18','2018-06-28']
    expected=(D('2.14')+D('.06'))/D('1.25')**4
    report={}
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("set search_path='src.candidate,main'")
        for t in ('HEI','HEI.A'):
            events=q("select date,value from actions where ticker=? and action='split' and date>'2012-12-01' order by date",[t]).fetchall()
            check(events==[(day,'1.25') for day in days],'event mismatch')
            amounts=q("select date,value from actions where ticker=? and action='dividend' and date like '2012-12-%' order by date",[t]).fetchall()
            total=sum(D(v) for _,v in amounts)
            report[t]=dict(dividends=amounts,sum=str(total),issuer_adjusted_total=str(expected),difference=str(total-expected),status='HOLD_EX_DATE')
        q("""create temp table check_prices as with factors as (select ticker,date,close,closeunadj,
          (case when date<'2013-10-23' then 2.44140625 when date<'2017-04-19' then 1.953125
          when date<'2018-01-18' then 1.5625 when date<'2018-06-28' then 1.25 else 1 end)::decimal(10,8) factor
          from stocks where ticker in ('HEI','HEI.A') and date>='2012-12-01')
          select *,abs(close::decimal(14,6)*factor-closeunadj::decimal(14,6))>0.0005*(1+factor) outside,
          'HOLD' eligibility from factors""")
        results=q('select ticker,factor::varchar,min(date),max(date),count(*),countif(outside) from check_prices group by all order by 1,3').fetchall()
        p=Q/'heico_price_review.parquet'
        guard(p)
        tmp=p.with_suffix('.part')
        q(f"copy (select * from check_prices order by ticker,date) to '{tmp}' (format parquet)")
        check(q(f"select count(*) from read_parquet('{tmp}')").fetchone()==q('select count(*) from check_prices').fetchone(),'readback')
        tmp.replace(p)
    write(Q/'Q08_heico.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',docs=docs,dividends=report,price_columns=['ticker','factor','first','last','rows','outside'],prices=results,file=str(p),sha256=sha(p),scope='2012-12 onward. Cash paid total verified, not ex-date attribution. Test close times factor against vendor unadjusted with 0.0005 sensitivity per price. Original OHLC, volume and total return require separate evidence.'))
    print(report,results)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):run()
