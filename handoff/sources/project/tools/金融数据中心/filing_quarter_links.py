"""Map revised-quarter inconsistencies to archived AR observations. No historical restatement or valuation."""
from pathlib import Path
import re,os,tempfile
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_quarter_sums import DATA as WINDOWS,REPORT,SCOPE,POLICY as BASE
from filing_actual_inputs import DATA as HIST,RESULT
from filing_case_sources import REF
from filing_quarter_replay import PROOF as AUDIT
from filing_gap_review import REPORT as GAP
from filing_gap_resume import PROOF as RAW
from merger_filings_review import clean
SCRIPT=Path(__file__)
OUT=WORK/'四季差异与历史引用'/sha(SCRIPT)[:16]
DIR=OUT/'试算对照'
DATA=DIR/'links.parquet'
PROOF=DIR/'回查.json'
POLICY=dict(BASE,目标='检查同代码、同报告期的历史旧版实际引用。区分资产、年度毛利与季度收入成本。对五个例外独立复读申报原件。',
 范围='全部四季差异窗口与归档 132 个月。年度只追踪毛利变动窗口，季度追踪收入或成本有差异的滚动四季。代码及日期是候选匹配，不能推断历史证券或会计主体必然相同。',
 判断规则='先按字段角色区分直接引用、无值、其他选择分支，再对比同日 MR 版本数值。分别报告完全一致、不同及缺值。不比较未来收益，不重算因子。',
 独立验收='按 MRY 与 MRT 独立核对同年末差额，排除滚动与年度重复。原申报和后续重述的不同不证明原报有错。不自动合并或替换版本。')
def originals():
    g=read(GAP)
    check(sha(GAP)==read(SCOPE)['source'] and g['source']==sha(RAW),'原件绑定')
    files=read(RAW)['files']
    def body(acc):
        f=Path(files[acc]['path'])
        check(sha(f)==g['headers'][acc]['raw'],'原件漂移')
        return f.read_bytes().partition(b'<DOCUMENT>')[2].partition(b'</DOCUMENT>')[0].partition(b'<TEXT>')[2].partition(b'</TEXT>')[0]
    def flat(acc):
        return ' '.join(re.sub(r'<[^>]+>',' ',body(acc).decode('latin1')).replace('$',' ').split())
    def numbers(s):
        return [int(x.replace(',','')) for x in re.findall(r'\d[\d,]*',s)]
    for acc in ('0000910066-94-000008','0000910066-94-000014'):
        t=flat(acc)
        check('FOR THE FISCAL QUARTER ENDED JANUARY 31, 1994' in t and 'Total assets 310,283,600 280,776,842' in t
            and '173,828,140 159,478,989' in t and 'Cost of goods sold 132,603,330' in t and
            g['headers'][acc]['date']=='1994-01-30','期间')
    dx=flat('0000813298-98-000021')
    check('Total assets 105,495 148,984 116,399' in dx and 'October 31, 1998' in dx and 'thousands, except share' in dx,'资产')
    rows={}
    for m in re.finditer(rb'(?is)<tr\b[^>]*>(.*?)</tr>',body('0001437749-16-025451')):
        s=' '.join(clean(m[1]).split())
        for name in ('Total assets','Net revenue','Cost of revenue','Gross profit'):
            if s.startswith(name+' ') and m.start() in (58875,105688,108996,112784):
                check(name not in rows,'多行')
                rows[name]=numbers(s)
    check([rows[n][0]*1000 for n in ('Total assets','Net revenue','Cost of revenue','Gross profit')]==g['results']['SPDC']['inputs'] and
          all(r-c==p for r,c,p in zip(rows['Net revenue'],rows['Cost of revenue'],rows['Gross profit'],strict=True)),'季报')
    for acc in g['results']['MRVL']['confirmations']:
        t=flat(acc)
        check(re.search(r'Total assets\.* 16,563 46,500 57,542',t) and re.search(r'JANUARY 31,.{0,90}APRIL 30,.{0,65}1999 2000 2000',t),'对照列')
    t=flat('0000950123-03-014068')
    notes=t.split('(11) QUARTERLY FINANCIAL DATA (UNAUDITED):',1)[1]
    check('Amounts in thousands' in notes[:100] and 'Fourth Quarter' in notes[:200],'附注')
    q=numbers(notes.split('Fiscal 2003 Net revenues ',1)[1].split('Income (loss)',1)[0])
    check(len(q)==8,'季报数')
    annual=[sum(q[:4]),sum(q[4:])]
    evidence=g['results']['DLHC']
    check([v[0]//1000 for v in evidence['quarters']]==q[:4] and [v[2]//1000 for v in evidence['quarters']]==q[4:]
      and annual==[62805,12190] and (annual[0]-annual[1])*1000==evidence['annual'][1],'季度加总')
    for acc,v in evidence['contrasts'].items():
        txt=flat(acc)
        z=txt.split('For the nine months ended June 30, 2002 2003 As Restated',1)[1]
        hits=numbers(z.split('Gross profit',1)[0])
        check([hits[0],hits[2]]==v['ytd'][:2] and [a-b for a,b in zip(evidence['annual'],v['residual'])]==v['ytd'],'版本')
    return dict(quarter_rows=rows,annual=annual,compared=5)
def run():
    guard(OUT,4<<30)
    doc=read(AUDIT);meta=read(REF)
    check(sha(AUDIT)=='708088abf885635480fc8c9fa778c97d15b689fe5e9cc4924e49f6f61063cf27' and sha(REPORT)==doc['source'] and
       sha(WINDOWS)==read(REPORT)['data'] and sha(HIST)==read(RESULT)['data']==read(GAP)['archive'] and
       sha(Path(meta['fact']['path']))==meta['fact']['sha256'] and sha(SCOPE)==read(REPORT)['binding'],'输入')
    original=originals()
    parts=read(SCOPE)['parts']
    check(all(sha(Path(p))==h for p,h in parts.items()),'分区')
    with connect() as db:
        q=db.execute
        db.read_parquet(str(WINDOWS)).create_view('w')
        db.read_parquet(str(HIST)).create_view('refs')
        db.read_parquet(meta['fact']['path']).create_view('f')
        db.read_parquet(list(parts),hive_partitioning=False).create_view('raw')
        check(q("""select count(*) from w a left join w b on a.ticker=b.ticker and a.day_end=b.day_end and b.dimension='MRT'
              where a.dimension='MRY' and (b.ticker is null or a.has_gap<>b.has_gap or (a.has_gap and
              (a.diff_revenue,a.diff_cor,a.diff_gp) is distinct from (b.diff_revenue,b.diff_cor,b.diff_gp)))""").fetchone()==(0,),'年末差异重叠')
        q("""create temp table exposed as
          with keys as (select ticker,day_end as target,day_end as rpt,'ARY' as branch from w where dimension='MRY' and diff_gp<>0
             union all select ticker,day_end,unnest([d0,d1,d2,d3]),'ARQ' from w where dimension='MRT' and (diff_revenue<>0 or diff_cor<>0))
          select ticker,cast(rpt as varchar) reportperiod,branch,list(distinct target order by target) as dates from keys group by 1,2,3""")
        q("""create temp table tied as
          select r.security_id,r.observation_date,r.ordinal,r.branch,r.dependency,f.ticker,f.reportperiod,f.date,f.fiscalperiod,x.dates,
             r.reads_gp,r.reads_revenue_cor,f.gp as old_gp,f.revenue as old_revenue,f.cor as old_cor,
             m.gp as mr_gp,m.revenue as mr_revenue,m.cor as mr_cor,m.fiscalperiod mr_fp,
             case when not (r.reads_gp or r.reads_revenue_cor) then 'NOT_USED'
                  when f.fiscalperiod<>m.fiscalperiod then 'FISCAL_LABEL'
                  when r.reads_gp then case when nullif(m.gp,'') is null or nullif(f.gp,'') is null then 'MISSING'
                         when m.gp::bigint=f.gp::bigint then 'SAME' else 'DIFFERENT' end
                  when nullif(m.revenue,'') is null or nullif(m.cor,'') is null or nullif(f.revenue,'') is null or nullif(f.cor,'') is null then 'MISSING'
                  when m.revenue::bigint=f.revenue::bigint and m.cor::bigint=f.cor::bigint then 'SAME' else 'DIFFERENT' end as comparison
          from refs r join f using(security_id,ordinal)
          join exposed x on f.ticker=x.ticker and f.reportperiod=x.reportperiod and r.branch=x.branch
          join raw m on x.ticker=m.ticker and x.reportperiod=m.reportperiod and m.dimension=if(x.branch='ARY','MRY','MRQ')""")
        expected=q("""select count(*) from refs r join f using(security_id,ordinal)
            where exists (select 1 from exposed e where e.ticker=f.ticker and e.reportperiod=f.reportperiod and e.branch=f.dimension)""").fetchone()[0]
        check(q("""select count(*),count(distinct (security_id,observation_date,ordinal,branch)),countif(reads_gp and branch<>'ARY' or reads_revenue_cor and branch<>'ARQ') from tied""").fetchone()==
              (expected,expected,0),'引用唯一性')
        detail=[list(x) for x in q("""select branch,comparison,count(*),count(distinct ordinal),count(distinct (security_id,observation_date))
            from tied group by all order by 1,2""").fetchall()]
        monthly=[list(x) for x in q("""with p as (select security_id,observation_date,
             bool_or(comparison='DIFFERENT') as differs,bool_or(comparison in ('MISSING','FISCAL_LABEL')) as limited
             from tied where comparison<>'NOT_USED' group by 1,2)
             select differs,limited,count(*),count(distinct security_id) from p group by 1,2 order by 1,2""").fetchall()]
        counts=list(q("""select count(*),count(distinct (security_id,observation_date)),count(distinct security_id),count(distinct ordinal)
             from tied where comparison<>'NOT_USED'""").fetchone())
        check(counts==[102929,45330,2169,21809] and sum(v[2] for v in monthly)==counts[1],'归档用途')
        OUT.mkdir(exist_ok=True,parents=True)
        if not DIR.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as td:
                stage=Path(td)/'result';stage.mkdir();p=stage/DATA.name
                q(f"copy (select * from tied order by security_id,observation_date,ordinal) to '{p}' (format parquet,compression zstd)").fetchall()
                r=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,source=sha(AUDIT),original=original,
                    raw=sha(RAW),archive=sha(HIST),ref=sha(REF),data=sha(p),detail=detail,monthly=monthly,counts=counts,eligible=False,corrected=0)
                save_new(stage/PROOF.name,r);guard(OUT,4<<30);os.rename(stage,DIR)
        d=read(PROOF)
        check(sha(DATA)==d['data'] and d['detail']==detail and d['monthly']==monthly and d['counts']==counts and
            q("""select count(*) from ((select * from tied except all select * from read_parquet(?)) union all
             (select * from read_parquet(?) except all select * from tied))""",[str(DATA),str(DATA)]).fetchone()==(0,),'回读')
        print(sha(PROOF),counts,detail,monthly)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
