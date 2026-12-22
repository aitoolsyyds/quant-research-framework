"""Cross-check arrival and source-specific exceptions against original keys, retaining all non-matches."""
from currency_use_v321 import BASE,OUT,RAW_INDEX
from receipt_selected_v321 import HERE,REPORT0
from verify_receipt_bounds_v321 import DEST,PROOF
from receipt_bounds_v321 import RESULT
from receipt_inputs_v321 import *
from decimal import Decimal
from collections import Counter
from ary_publication_days_v321 import attach
CODE=Path(__file__).resolve()
OUTPUT=ROOT/('收件结论-'+sha(CODE)[:12])
def run():
    guard(ROOT,3<<30)
    with connect() as db,TemporaryDirectory(dir=ROOT) as t:
        tmp=Path(t)/'stage'
        tmp.mkdir()
        pins,times=archive(db)
        db.fetchall()
        attach(db)
        for r,h in [(RESULT,'fafeaab0c3598806efd3c1044b20591f866517c4a294ba163c73cf1f66e0f052'),
                    (PROOF,'81720c17d537354028d3110f418b0dc034ecede6d1479e2ae889973ba36e81e4'),
                    (REPORT0,'488f8158d352ca261197257a89fd6f3820caccc45923daae4d67c8e64d9bebe3'),
                    (OUT/'核对.json','ccdeb29bd4e8808db5b5489de55df810087852c92a0623b1aa3912ef59824f06'),
                    (BASE/'核对.json','b822df7c6e54da7d31e21000e84ac0f9a43c73a8dfc08921048acb462fc090e8')]:
            bind(r,h,pins)
            doc=read(r)
            check(not doc['formal'] and not doc['returns_read'] and doc['times']==times,'state')
            for name,digest in doc['files'].items():bind(r.parent/name,digest,pins)
        bind(RAW_INDEX,'7838568f002e859f047e59fd60616722ac030bdc5c080d8f223b3442729fcaa8',pins)
        p=read(RAW_INDEX)['pins']['财报版本']
        db.read_parquet(bind(Path(p['path']),p['sha256'],pins)).create_view('v')
        db.read_csv(str(BASE/'币种差异与选报.csv'),all_varchar=True).create_view('rev')
        db.read_parquet(str(RESULT.parent/'交付时点.parquet')).create_view('y')
        db.read_parquet(str(HERE/'年报逐次.parquet')).create_view('selected')
        q=db.execute
        q("set timezone='America/New_York'")
        q("""create temp table gaps as select y.new_code,y.sid,y.cik,y.adsh,y.file_day,y.reportperiod,y.dimension,y.lag_n,y.deadline,
              ?::timestamptz prev_pack,y.arrived,y.new_updated, y.new_gp,y.new_assets,
              (select count(*) from old_fundamentals a left join old_id i using(ticker)
              where (a.ticker=y.new_code or i.sid=y.sid or i.cik=y.cik) and a.reportperiod=y.reportperiod) possible,
              (select count(*) from selected s where s.sid=y.sid and s.reportperiod=y.reportperiod) used,
              (select count(*) from old_id i where i.sid=y.sid and i.cik=y.cik and i.ticker=y.new_code) prior_identity
          from y where y.has_inputs and y.nasdaq_hint and link_state='EXACT' and version_state='NEW_ONLY' and
             y.deadline<?::timestamptz""",[times['old_fundamentals']]*2)
        check(q("select count(*),sum(possible),sum(used),sum(prior_identity) from gaps").fetchone()==(9,0,0,7),'missing data scope')
        check(q("select distinct new_code,sid,cik from gaps where prior_identity=0").fetchall()==[('NACB','SHARADAR:6401785','0001947463')],'separate mapping')
        check(q("""select count(*) from old_tickers where ticker='NACB' or permaticker='6401785' or right(secfilings,10)='0001947463'""").fetchone()==(0,),'prior reference')
        check(q("""select count(*) from new_tickers where ticker='NACB' and permaticker='6401785' and right(secfilings,10)='0001947463' and firstadded='2026-12-10' and "table"='fundamentals'""").fetchone()==(1,),'new mapping')
        gaps=q("select lag_n,string_agg(new_code,',' order by new_code) from gaps where prior_identity=1 group by 1 order by 1").fetchall()
        check(gaps==[(2,'CVBF,NLST,VIVK'),(5,'CVBF,NLST'),(10,'CVBF,NLST')],'lag coverage')
        q("""copy (select *,if(prior_identity=1,\'PRIOR_ID_CONFIRMED\',\'NEW_MASTER_ONLY\') mapping from gaps order by lag_n,file_day) to ? (format csv,header)""",[str(tmp/'截止后仍未在旧包中出现.csv')])
        check(q("""select count(*),count(distinct ordinal),sum(annual_scores::int),sum(mixed_scores::int),
            countif(eligible::boolean),countif(disposition='HOLD_UNIT_REVIEW') from rev""").fetchone()==(1360,1360,6,0,0,1359),'currency flags')
        check(q("""select count(*),count(b.g_rank),count(b.eq_rank),countif(b.g_rank<=20) from board b
            join rev d on b.idx=d.ordinal::bigint and b.sid=d.security_id""").fetchone()==(1830,6,0,0),'annual use')
        issues=q("""select a.ticker,a.dimension,a.reportperiod,a.accession,a.fact_unit,a.context_rows,v.gp,v.assets,v.revenue,v.cor,
            a.annual_scores,a.mixed_scores from rev a join v on a.ordinal::bigint=v.ordinal and a.security_id=v.security_id
            where a.evidence='VALUE_REVIEW' order by 1,3""").fetchall()
        detail=[]
        for sym,dim,end,acc,u,ctx,g,a,r,c,n,m in issues:
            values={name:Decimal(val) for name,unit,val,days,ns in json.loads(ctx) if unit==u}
            check(u=='CAD' and values['Assets']==Decimal(a) and Decimal(r)-Decimal(c)==Decimal(g)!=values['GrossProfit'] and int(n)==int(m)==0,'difference')
            detail.append([sym,dim,end,acc,u,r,c,g,values['GrossProfit'],Decimal(g)-values['GrossProfit'],a,n,m,'隔离待核'])
        check(len(detail)==4,'count')
        csvfile(tmp/'毛利口径待核.csv',['股票 维度 期间 申报号 原报单位 供应商收入 供应商销售成本 供应商毛利 原报毛利 供应商减原报 总资产相符值 年报名次使用次数 混合名次使用次数 状态'.split(),*detail])
        stats=dict(unobserved=[list(r) for r in gaps],different=len(detail),new_master_only="NACB",quarter_only=True,affected_annual_scores=0)
        save(tmp,OUTPUT,CODE,pins,times,stats,'NACB仅后批有身份，不计入已对齐集合。第一批收件时间晚于假设截止且同一主体同期全部维度均无记录。不能用作供应商首次可得时刻或历史延迟分布。四项不一致按字段和版本保留，不人工修正。')
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()

