"""Reconcile paper statement lines and recompute two historical slices using SQL windows."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
from center import M,sha,read,write,check,guard,external_output_lock
from trial_v32 import task_check,record
from verify_trial_v32 import rows
from currency_scope_v321 import OUT,REPORT,BASE,RAW
from filing_history import clean
from normalize import connect

CODE=Path(__file__).resolve()
PROOF=OUT/('独立复核-'+sha(CODE)[:12]+'.json')


def main():
    guard(PROOF)
    task_check()
    digest='6ccb5b0b7e6739c0d096865bf35b11c55fc78db8fb8fa47e6ed2966b56e45c4c'
    check(sha(REPORT)==digest,'source')
    meta=read(REPORT)
    check(not any(meta[k] for k in ('formal','returns_read','applied')),'scope')
    for k,h in meta['pins'].items():check(sha(Path(k))==h,k)
    for k,h in meta['files'].items():check(sha(OUT/k)==h,k)
    p=RAW/'842295/000084229514000057/x10q2014q3.htm'
    check(sha(p)==meta['sec'][str(p.relative_to(RAW))]['sha256'],'statement')
    body=clean(p.read_text(errors='replace'))
    anchor='GROSS MARGIN 1,508 1,581 5,167 4,787'
    title='Condensed Consolidated Income Statements (Unaudited)'
    i,=[j for j in range(len(body)) if body.startswith(anchor,j) and title in body[max(0,j-320):j]]
    check( 'In thousands, except per share amounts' in body[i-320:i] and
          'Three Months Ended September 30' in body[i-320:i] and '2014 2013 2014 2013' in body[i-240:i] and
          'NET SALES $ 11,317' in body[i-150:i] and 'Cost of sales 9,809' in body[i-90:i],'paper')
    legs=rows(OUT/'四季核算.csv')
    check([int(legs[0][k]) for k in ('收入','成本','毛利')]==[1000*x for x in [11317,9809,1508]],'amount unit')
    ratio=sum(Decimal(r['毛利']) for r in legs)/Decimal(legs[-1]['总资产'])
    check(len(legs)==4 and ratio==Decimal(4807)/43869,'legs')
    stream=rows(OUT/'203条映射.csv')
    check(Counter(r['原报映射'] for r in stream)=={'同申报':26,'同期间不同申报':2,'未定位':175},'counts')
    s,=[r for r in stream if int(r['其中有名次'])]
    check(s['原报申报']==legs[0]['申报'] and s['原标签']=='MYR' and s['币种']=='USD' and
          s['永久编号']=='SHARADAR:198156' and s['其中有名次']=='2','source key')
    with connect() as db:
        db.read_csv(str(OUT/'隔离敏感性.csv'),all_varchar=True,header=True).create_view('replay')
        db.read_parquet(str(BASE/'2015/月末诊断.parquet')).create_view('hist')
        q=db.execute
        q("""create temp table ranks as with base as (
            select d,sid,gp_raw,exact,g_score,g_pos,eq_pos from hist where d in ('2015-11-30','2015-12-31') and g_pos is not null),
            duals as (select *,false alt from base union all select *,true alt from base where sid!='SHARADAR:198156')
            select *,row_number() over(partition by d,alt order by gp_raw desc,sid) pos,
             (rank() over(partition by d,alt order by gp_raw)+(count(*) over(partition by d,alt,gp_raw)-1)/2)
                *100/count(*) over(partition by d,alt) score from duals""")
        check(q("""select count(*),count(distinct (d,sid)),countif(sid='SHARADAR:198156' and eq_pos is null and exact='4807/43869')
             from ranks""").fetchone()==(1376,689,2),'population')
        check(q("""select count(*) from ranks h full join
          (select 月末 d,永久编号 sid,regexp_replace(精确值,'^''-','-') exact,原名次::int p,原百分位::double s,false alt from replay union all
           select 月末,永久编号,regexp_replace(精确值,'^''-','-'),敏感性名次::int,敏感性百分位::double,true from replay where 敏感性名次 is not null) x
          using(d,sid,exact,alt) where p is distinct from pos or s is null or abs(s-score)>1e-10
          or (not alt and (g_pos<>pos or abs(g_score-score)>1e-10))""").fetchone()==(0,),'all scores')
        totals=q("""select d,count(*),countif(pos<>g_pos),countif(pos<=20 and pos<>g_pos),
            countif(abs(score-g_score)>1e-10),countif(pos<=20 and abs(score-g_score)>1e-10)
            from ranks where alt group by d order by d""").fetchall()
        check(totals==[('2015-11-30',343,34,0,342,19),('2015-12-31',344,34,0,343,19)],'effect')
    data=dict(program=sha(CODE),source=digest,sql_rows=1376,totals=[list(r) for r in totals],
              columns='日期 暂缓后分母 名次变化 前20名次变化 分数变化 前20分数变化'.split(),
              grade='C',returns_read=False,formal=False,applied=False,
              scope='纸面列按千倍回算，数值相符。独立查两期并列、分母、名次与百分位。保留币种疑点。')
    if not PROOF.exists():write(PROOF,data)
    check(read(PROOF)==data,'receipt')
    record('05',PROOF)
    print(PROOF,sha(PROOF),totals)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
