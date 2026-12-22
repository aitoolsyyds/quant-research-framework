from filing_history import *
from normalize import connect
from decimal import Decimal
def audit():
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog')
    evidence={}
    for ticker,rel,terms,state in [
      ('DXF','1471515/000095012724000067/a_6_amendment_no_5.htm',['Dunxin Financial Holdings Limited','December 4, 2024','480 Shares” with','receive 60,000 Shares'],'DEPOSIT_AGREEMENT'),
      ('CIDI','892553/000119312503051982/d8k.htm',['September 15, 2003','Old Chart common stock were cancelled','received 5% of the initial equity','exercise of new warrants'],'REORGANIZATION_HOLD'),
      ('SCPX','1476963/000107997324001071/ex99x1.htm',['approved a final split ratio of 1-for-200','July 18, 2024 on a post-split basis','SCPX'],'TRADING_SCHEDULE'),
      ('DCFCQ','1862490/000110465924037963/tm247645d2_6k.htm',['every two-hundred (200) Shares be consolidated into one (1) Share','April 2, 2024 or such later date'],'CONDITIONAL_DATE')]:
        rec,s=fetch(rel)
        check(all(t in s for t in terms),ticker)
        evidence[ticker]=dict(source=rec,anchors=terms,scope=state)
    check(Decimal(480)/60000==Decimal('0.008'),'units')
    evidence['DXF'].update(underlying_before=480,underlying_after=60000,ads_multiplier='0.008',ratio_multiplier='125',excluded_meeting_notice=sha(Q/'DXF_notice.json'))
    evidence['BNAUF']=dict(scope='APPROXIMATE_ONLY',reported_old_shares='~162.1',vendor_implied_old_shares=str(1/Decimal('0.00617284')),source='https://www.marketscreener.com/quote/stock/BATTLE-NORTH-GOLD-CORPORA-1411494/news/Rubicon-Minerals-Announces-Completion-of-Restructuring-Transaction-and-Details-on-Trading-Resumpti-23583471/',limitation='Republished issuer announcement. Confirm final terms and security mapping.')
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("""create temp table adr as select a.ticker,a.date,a.value as adr_ratio,b.value as stock_split
          from src.candidate.actions a left join src.candidate.actions b on a.ticker=b.ticker and a.date=b.date and b.action='split'
          where a.action='adrratiosplit'""")
        check(q('select count(*) from adr').fetchone()==q("select count(*) from src.candidate.actions where action='adrratiosplit'").fetchone(),'duplicate')
        q("""create temp table audit as with quotes as (
          select ticker,date,close,closeunadj,lag(date) over w prev_day,lag(close) over w prev_close,lag(closeunadj) over w prev_raw
          from src.candidate.stocks where ticker in (select ticker from adr) window w as (partition by ticker order by date)),
          metrics as (select a.*,q.prev_day,q.close,q.closeunadj,q.prev_close,q.prev_raw,
          (q.close::double*q.prev_raw::double)/nullif(q.closeunadj::double*q.prev_close::double,0) implied,
          coalesce(a.stock_split::double,1.0) expected from adr a left join quotes q using(ticker,date))
          select *,case when implied is null then 'NO_PAIR' when abs(implied/expected-1)>0.02 then 'REVIEW_CHANGE' else 'WITHIN_SCREEN' end comparison,
          'HOLD' eligibility from metrics""")
        check(q("select adr_ratio,stock_split,implied from audit where ticker='DXF' and date='2024-12-04'").fetchall()[0][:2]==('125.0','0.008'),'DXF')
        for t,day,expected in [('DXF','2024-12-04',0.008),('ELVR','2025-09-22',1)]:
            r=q("select implied from audit where ticker=? and date=?",[t,day]).fetchall()
            check(len(r)==1 and abs(r[0][0]-expected)<1e-9,'price replay')
        exceptions=q('''select a.ticker,a.date,t.firstpricedate,a.prev_raw,a.closeunadj,a.prev_close,a.close,a.expected,
          case when a.date<t.firstpricedate then 'BEFORE_SERIES'
          when abs(a.prev_raw::double-a.expected*a.closeunadj::double*a.prev_close::double/a.close::double)<=0.0005 then 'POSSIBLE_ROUNDING'
          else 'REVIEW' end reason from audit a left join src.candidate.tickers t on a.ticker=t.ticker and t."table"='stocks'
          where a.comparison<>'WITHIN_SCREEN' order by 1''').fetchall()
        evidence['exceptions']=[dict(zip(['ticker','date','first_price','prior_unadjusted','current_unadjusted','prior_close','current_close','ratio','screen'],r)) for r in exceptions]
        evidence['precision_assumption']='Sensitivity only. Test rounding of prior unadjusted price to nearest 0.001. Does not establish source precision.'
        check(len(exceptions)==4,'exceptions changed')
        print([(r[0],r[-1]) for r in exceptions])
        dest=Q/'adr_ratio_review.parquet'
        guard(dest)
        tmp=dest.with_suffix('.part')
        q(f"copy (select * from audit order by ticker,date) to '{tmp}' (format parquet)")
        counts=q(f"select stock_split is not null,comparison,count(*) from read_parquet('{tmp}') group by all order by 1,2").fetchall()
        check(sum(r[2] for r in counts)==q('select count(*) from adr').fetchone()[0],'coverage')
        for a,b in [('audit',f"read_parquet('{tmp}')"),(f"read_parquet('{tmp}')",'audit')]:
            check(q(f'select * from {a} except all select * from {b}').fetchone() is None,'readback')
        tmp.replace(dest)
    write(Q/'Q08_adr.json',dict(status='PARTIAL',catalog=ref['sha256'],at=now(),evidence=evidence,file=str(dest),sha256=sha(dest),groups=counts,columns=['same_day_split','comparison','events'],rule='Screen only, 2% relative. ADR ratio is not a second position multiplier.'))
    print(counts)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):audit()
