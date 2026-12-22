"""Q16. Test an orthogonal value check and its blind spots against the supplier archive."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,guard,read,check,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from form13_axis_replay import inputs,rows
from form13_unit_cohort import PROOF,BATCH,DAY
from form13_unit_cohort_check import RESULT,OUT as PREV,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'持仓原包未超界复查'/sha(SCRIPT)[:16]/PREV.parent.name
FINAL=OUT/'价量核对'
RECEIPT=FINAL/'原包比对.json'
POLICY=dict(BASE,目标='原供应商与申报金额相近也不等于持仓市值一致。用独立报价与申报股数检查同样范围的所有键，保留不同容差的影响。',
  业务边界='只有所列普通股同码同价候选可比。收盘估值是假设，不证明申报价、股票身份、时点或单位。全部保留，异常不作实错认定。',
  容差='比较原包金额与收盘价乘申报股数。超过 50000 美元另列。额外允许数量半格 50 股造成的估值差，作敏感性分析。恰好等于界限不列超界。',
  判断规则='先重算所有样本，再按原告警、只相容千美元、只相容美元和不能解释分组。逐键并列，保留两种方法不同的判定。',
  输入='固定 2026Q3 原始持仓 ZIP 与经原件独立重建的价格、申报股数及总额。',输出='逐键估值差与敏感性标记，群组对照、反例与回查索引。',
  独立验收='SQL 以定点数在存档层计算，用原包读回的未缩放字符串在 Python 用十进制重新算。核查每一键。')
def run():
    guard(OUT,4<<30)
    check(sha(RESULT)=='bfc2e6872de0ae3b83246786416a31fbde5168c576a60a6517c1b10ac6221206'
         and read(RESULT)['comparison']==sha(PROOF) and all(sha(BATCH/n)==h for n,h in read(PROOF)['files'].items()),'原件与对照')
    cfg,hashes=inputs()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'范围.json',dict(script=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,
              sources=hashes,proof=sha(PROOF),independent=sha(RESULT),eligible=False))
    if not FINAL.exists():
        with TemporaryDirectory(dir=OUT) as temp,connect() as db:
            folder=Path(temp)
            file=folder/'逐键.parquet'
            db.read_parquet(str(BATCH/'checks.parquet')).create_view('originals')
            q=db.execute
            q("""create temp table calc as with diffs as (select investorid,ticker,accession_number,
                  numeric_test,case when k and not usd then 'K' when usd and not k then 'D'
                  when k and usd then 'B' else 'N' end as unit_case,
                  (reported_qty*close_px-cash) as delta,close_px,cash=0 as zero_amount from originals)
                  select *,abs(delta)>50000 as suspect,abs(delta)>50000+50*close_px as robust from diffs""")
            q('copy (select * from calc order by investorid,ticker) to ? (format parquet,compression zstd)',[str(file)])
            cursor=q("""select c.*,o.qty,o.cash,o.reported_qty,o.reported_cash from read_parquet(?) c
                    join originals o using(investorid,ticker,accession_number)""",[str(file)])
            cases={(r[0],r[1]):r[2:] for r in cursor.fetchall()}
            check(len(cases)==41316,'键数')
            summary=Counter();quarter=0
            for t,i,kind,d,v,u in rows('holdings',cfg):
                quarter+=1
                check(d==DAY,'日期')
                if kind!='SHR' or (i,t) not in cases:continue
                a,label,hyp,gap,px,zero,flag,robust,qty,cash,rq,rv=cases.pop((i,t))
                amt=Decimal(v)*1000000;units=Decimal(u)*1000
                check((amt,units)==(cash,qty),'原包与标准表')
                boundary=max(abs(amt-rv),abs(units-rq)*1000)
                check(label==('OUTSIDE' if boundary>50000 else 'BOUNDARY' if boundary==50000 else 'INSIDE'),'原判定')
                estimate=px*rq
                wide=not (amt-50000<=estimate<=amt+50000)
                strong=not (amt-50000-px*50<=estimate<=amt+50000+px*50)
                check((gap,zero,flag,robust)==(estimate-amt,amt==0,wide,strong),'边界重放')
                group='prior_outside' if label=='OUTSIDE' else 'controls'
                summary[group]+=1
                if wide:
                    summary[group+'_gap']+=1
                    summary[group+'_robust']+=int(strong)
                    if group=='controls':
                        summary['gap_'+hyp]+=1
                        summary['zero_'+hyp]+=int(zero)
                        summary['robust_'+hyp]+=int(strong)
            check(not cases and quarter==2557930,'季度范围或未回读')
            stats={}
            for name,where in [('all','true'),('strict','robust'),('thousands',"unit_case='K'"),('other',"unit_case='N'")]:
                x=q("""select count(*),count(distinct accession_number),count(distinct ticker),countif(zero_amount),
                     countif(robust),countif(numeric_test='BOUNDARY') from calc where numeric_test<>'OUTSIDE' and suspect and """+where).fetchone()
                stats[name]=dict(zip(('n','filings','tickers','zero','wider_bound','edge'),x))
            check(stats['all']['n']==summary['controls_gap'] and stats['strict']['n']==summary['controls_robust']
              and stats['thousands']['n']==summary['gap_K'] and stats['other']['n']==summary['gap_N'],'分组')
            save_new(folder/RECEIPT.name,dict(binding=mark,quarter=quarter,totals=dict(summary),controls=stats,sha256=sha(file),eligible=False,corrected=0))
            folder.rename(FINAL)
    result=read(RECEIPT)
    check(result['binding']==mark and sha(FINAL/'逐键.parquet')==result['sha256'],'回读')
    print(RECEIPT,sha(RECEIPT),result)
if __name__=='__main__':
    with external_output_lock(M/'持仓原包未超界复查.lock'):run()
