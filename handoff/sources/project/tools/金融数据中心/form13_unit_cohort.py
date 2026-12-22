"""Q16. Include negative controls, preserve the previous alerts, test each line separately."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from form13_unit_replay import OUT as PRIOR,REPORT,VALUE,source
from form13_quarter_axes import REVIEW,DAY,KEYS
from form13_value_basis import evaluate,POLICY as BASE
from form13_rollpositions import OLD,POS,HISTORY
from form13_rollaudit import DELTA

SCRIPT=Path(__file__)
OUT=WORK/'持仓未报警对照'/sha(SCRIPT)[:16]/PRIOR.parent.name
BATCH=OUT/'全组'
PROOF=BATCH/'逐行核对.json'
POLICY=dict(BASE,目标='避免只看金额超界项。对同样范围中未报警、恰在边界及数量超界的记录，逐一回到申报明细。保留旧试验的全部键。',
  范围='2026Q3 全部 SHR 分母。两源价格相等、同季清单与主档普通股、直接匹配、类别唯一、无合报和额外管理人风险、申报金额及数量正。入组不看供应商差额。',
  判断规则='申报总额与每行分别核对。另计向下、向上取千元整额的相容性。除被测键外，单独统计同份申报中未超界键，不能用同一行支持自身。',
  业务边界='同一份申报的其他持仓是内部对照。不得将对照、倍数或截断相容性当作独立改值证据，也不外推到缺报价证券。',
  输出='对照组键、逐行结果、同份申报未超界组分布、金额合计掩盖行差异的反例。全部仅供核查。')
def config():
    cfg=source()
    d=DELTA/'全版本/原件核对.json'
    frozen={PRIOR/'价格重放.json':'c7f14719c274f086597bf72111f42aea80ecb9a340d90266102c33de3bb61440',
       REPORT:'7e1fbfc0c20a943f74e8d3d738907d179e2d1b9514e37d561311747eae47f9ea',
       OLD:'74b36399f55326e1bd75212e4c26cc7406961f5416e5b55917ece929120f1378',
       d:'f2bc8beaa93deb423edc1b02444d366cc902df552e196b8db6b0be627e9c12a9',
       HISTORY:'9da4e71ba53d8595373753c92539b4831cc313246c6c30b10e9a5f7aad80730a',
       REVIEW/'异动申报.json':'41139e5398b6fad768e6c1fcddbeea6bd46f6e3a1a58168a6daa15cd94194125',
       REVIEW/'管理人.json':'7c1473ef154c244e3d8366178eb3297656f017938ad3d03b7facb546089b9acf'}
    check(all(sha(f)==h for f,h in frozen.items()) and read(VALUE/'条件.json')==cfg and
          read(REPORT)['binding']==sha(VALUE/'条件.json') and all(sha(REPORT.parent/n)==h
          for n,h in read(REPORT)['files'].items()),'试验来源')
    parts={}
    for name,h in read(OLD)['parts'].items():
        p=POS/name/'回读.json'
        check(sha(p)==h,'分段回执')
        parts[str(p.parent/'INFOTABLE.parquet')]=read(p)['files']['INFOTABLE.parquet']
    changed={str(d.parent/'INFOTABLE.parquet'):read(d)['files']['INFOTABLE.parquet']}
    check(all(sha(Path(f))==h for f,h in (parts|changed).items()),'逐行提取物')
    return cfg,dict(day=DAY,version=RULE,snapshot=V,plan=sha(PLAN),script=sha(SCRIPT),rule=POLICY,
        originals=parts,changed=changed,sources={str(f):h for f,h in frozen.items()},keys=sha(KEYS),eligible=False)
def analyze(db,b,folder):
    q=db.execute
    q('select 1').fetchall()
    for name,group in [('oldinfo','originals'),('newinfo','changed')]:
        db.read_parquet(list(b[group]),hive_partitioning=False).create_view(name)
    q("""create temp table lines as select * from oldinfo anti join
         (select distinct accession_number from newinfo) using(accession_number) union all select * from newinfo""")
    check(q("""select count(*),count(distinct accession_number),count(distinct (accession_number,ordinal))
              from lines""").fetchone()==(3708538,9037,3708538),'新旧申报重叠')
    q("""create temp table scope as select investorid,ticker,accession_number,cusip,close_px,n_lines,
          reported_qty,reported_cash,qty,cash,numeric_test,strict_scope,explanation,
          (numeric_test='OUTSIDE' and strict_scope) prior_alert
          from comp where price_check='SAME' and identified and n_shared=0 and classes=1 and
          not attention and method='DIRECT' and reported_qty>0 and reported_cash>0""")
    db.read_parquet(str(REPORT.parent/'review.parquet')).create_view('prior_review')
    key='investorid,ticker,accession_number,cusip,explanation'
    a='select '+key+' from scope where prior_alert'
    c='select '+key+' from prior_review where strict_scope'
    check(not q('('+a+' except all '+c+') union all ('+c+' except all '+a+')').fetchall(),'旧键双向差异')
    q("""create temp table perline as with r as (select l.accession_number,l.cusip,l.ordinal::int row_number,
          l.sshprnamt::bigint units,l.value::bigint amount,s.close_px*l.sshprnamt::bigint v
          from lines l join scope s using(accession_number,cusip)
          where l.sshprnamttype='SH' and l.putcall='')
          select *,abs(v-amount)*2<=1 as usd,abs(v-amount*1000)<=500 as k,
          v>=amount*1000 and v<(amount+1)*1000 as rounded_down,
          v<=amount*1000 and v>(amount-1)*1000 as rounded_up from r""")
    q("""create temp table checks as with totals as (select accession_number,cusip,count(*) n,
           sum(amount) observed_amount,sum(units) observed_qty,bool_and(usd) usd,bool_and(k) k,
           bool_and(rounded_down) rounded_down,bool_and(rounded_up) rounded_up
           from perline group by 1,2)
        select * from scope left join totals using(accession_number,cusip)""")
    counts=q("""select count(*),count(distinct (accession_number,cusip)),count(distinct accession_number),
       count(distinct ticker),countif(prior_alert),countif(strict_scope),countif(n_lines>1),
       countif(n is distinct from n_lines or observed_amount is distinct from reported_cash
       or observed_qty is distinct from reported_qty) from checks""").fetchone()
    check(counts==(41316,41316,3923,587,1488,41202,1120,0),'持仓组与逐行合计 '+str(counts))
    q("""create temp table filings as select accession_number,count(*) total,countif(prior_alert) alerts,
         countif(numeric_test<>'OUTSIDE') controls,
         countif(numeric_test<>'OUTSIDE' and k and not usd) k_controls,
         countif(numeric_test<>'OUTSIDE' and usd and not k) usd_controls,
         countif(k and not usd) only_k,countif(usd and not k) only_usd
         from checks group by 1""")
    def rows(statement):
        cur=q(statement)
        names=[v[0] for v in cur.description]
        return [dict(zip(names,row)) for row in cur.fetchall()]
    stats=dict(denominator=1759614,cohort=counts[0],excluded=1759614-counts[0],filings=counts[2],tickers=counts[3],
       lines=q('select count(*) from perline').fetchone()[0],multi=counts[6],prior=counts[4],corrected=0,
       results=rows("""select numeric_test,prior_alert,count(*) n,countif(explanation='THOUSANDS_ONLY') sum_k,
          countif(k and not usd) line_k,countif(usd and not k) line_usd,countif(usd and k) both_units,
          countif(not usd and not k) neither,countif(explanation='THOUSANDS_ONLY' and not k) lost_k,
          countif(explanation='DOLLAR_ONLY' and not usd) lost_usd from checks group by 1,2 order by 1,2"""),
       old=rows("""select explanation,count(*) n,countif(n_lines>1) multiple,countif(k) line_k,
          countif(rounded_down) floor_ok,countif(rounded_up) ceil_ok,
          countif(not (usd or k or rounded_down or rounded_up)) unexplained from checks where prior_alert group by 1 order by 1"""),
       contexts=rows("""select (alerts>0) flagged,count(*) filings,sum(alerts) n_alerts,sum(controls) n_controls,
          sum(k_controls) k_controls,countif(k_controls>0) with_k_controls,
          countif(controls=0) no_control,countif(only_k>0 and only_usd>0) mixed,
          countif(only_k>0) any_k,countif(only_usd>0) any_usd from filings group by 1 order by 1"""),
       contrasts=rows("""select explanation,k,count(*) n,countif(controls>0) testable,
           countif(k_controls>0) same_doc_k,countif(usd_controls>0) same_doc_usd,
           countif(controls>0 and controls=k_controls) all_controls_k
           from checks join filings using(accession_number) where prior_alert group by 1,2 order by 1,2"""))
    for name,order in [('perline','accession_number,row_number'),('checks','investorid,ticker'),('filings','accession_number')]:
        q('copy (select * from '+name+' order by '+order+') to ? (format parquet, compression zstd)',[str(folder/(name+'.parquet'))])
    return stats
def run():
    guard(OUT,8<<30)
    cfg,b=config()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'依据.json',b)
    if not BATCH.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            with TemporaryDirectory(dir=folder) as scratch:
                check(evaluate(db,cfg,Path(scratch))==read(REPORT)['stats'],'旧分母')
            stats=analyze(db,b,folder)
            save_new(folder/PROOF.name,dict(binding=mark,stats=stats,eligible=False,
                     files={f.name:sha(f) for f in folder.glob('*.parquet')}))
            folder.rename(BATCH)
    check(read(PROOF)['binding']==mark and all(sha(BATCH/n)==h for n,h in read(PROOF)['files'].items()),'回读')
    print(PROOF,sha(PROOF),read(PROOF)['stats'])
if __name__=='__main__':
    with external_output_lock(M/'持仓对照组.lock'):run()
