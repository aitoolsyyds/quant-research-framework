"""Measure overlapping comparison flags for the entire frozen three-field financial evidence set."""
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from center import guard,M,V,read,sha,check,external_output_lock
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import save_new
from filing_currency_replay import PROOF,AM,POLICY as BASE
from merger_periods import REPORT as PERIOD
SCRIPT=Path(__file__)
OUT=WORK/'财报并发差异逐项对账'/sha(SCRIPT)[:16]
REPORT=OUT/'全部分区.json'
POLICY=dict(BASE,目标='独立观察时间、主体、金额和单位差异，避免一个首要状态遮蔽其他证据。',
 范围='全部财务原始键的资产、负债和母公司权益三列。无单一可定位资产负债事实的单列为缺少对照，不可计作通过。',
 输入='37个逐键金额分区和原始定位、原报身份、单位与数值、供应商原值。保留现有主状态。',
 判断规则='只在定位到具体来源时逐条件打标。没有相同主体日期和货币的差额只用于核查。不可依据数额判断真值。单位、期间、披露日、主体、表单、金额、缺失可同时出现。',
 输出='逐分区覆盖和主状态统计、每条多项差异的键及原件行号、单一问题按原索引检索。既有历史归档标记不变。',
 独立验收='分区SQL与逐条Python十进制复算同一位图，逐项核对附加风险键。已知DTEAF、空字串、量级与多重差异为对照。')
FLAGS=['PERIOD','FILING_DAY','ISSUER','FORM','CURRENCY','NUMBER','MISSING_ORIGINAL','MISSING_SEC']
def bits(x):
    day,end,cik,issuer,form,original_form,period,filed,currency,unit,original,amount=x
    state=0
    if end.replace('-','')!=period:state|=1
    if day.replace('-','')!=filed:state|=2
    if cik!=issuer:state|=4
    if form!=original_form:state|=8
    if currency!=unit:state|=16
    if original and amount and Decimal(original)!=Decimal(amount):state|=32
    if not original:state|=64
    if not amount:state|=128
    return state
def run():
    guard(OUT,3<<30)
    check(sha(PROOF)=='0ca3c500d1292c15b4249d8660566969631a5409ba8c9aa707b3167f556c519c','旧档')
    control=['2024-03-10','2023-12-31','1','1','10-K','10-K','20231231','20240310','USD','USD','9','9.0000']
    check(bits(control)==0 and bits(control[:-1]+[''])==128 and bits(control[:-2]+['','0'])==64 and
          bits(control[:6]+['20231230','20240310','USD','CAD','9','9000'])==49,'多重差异')
    parts=read(PERIOD)['parts']
    check(len(parts)==37,'冻结范围')
    tally=Counter();overall=Counter();multi=[];summary={}
    with connect() as db:
        sql=db.execute
        for path,h in sorted(parts.items()):
            f=Path(path)
            check(sha(f)==h and read(f.parent/'回读.json')['values']==h,'金额分区')
            db.read_parquet(path,hive_partitioning=False).create_view('current_part',replace=True)
            totals=sql("""select field,result,count(*),count(amount),countif((amount is null)<>(unit is null))
               from current_part group by 1,2 order by 1,2""").fetchall()
            check(not any(x[4] for x in totals),'单位和数值定位')
            for name,result,n,m,_ in totals:
                overall[name,'rows']+=n
                overall[name,'located']+=m
            cur=sql("""select ticker,dimension,field,result,possible_id,pack,num_line,
                date,reportperiod,cik,issuer,form,original_form,period,filed,currency,unit,original,amount,
                (replace(reportperiod,'-','') is distinct from period)::int
                +2*(replace(date,'-','') is distinct from filed)::int
                +4*(cik is distinct from issuer)::int+8*(form is distinct from original_form)::int
                +16*(currency is distinct from unit)::int
                +32*coalesce(nullif(original,'')::decimal(38,4)<>nullif(amount,'')::decimal(38,4),false)::int
                +64*(nullif(original,'') is null)::int+128*(amount='')::int as mask
                from current_part where amount is not null""")
            counts=Counter()
            while batch:=cur.fetchmany(30000):
                for row in batch:
                    mask=bits(row[7:-1])
                    check(mask==row[-1],'复算')
                    name=row[2];result=row[3]
                    counts[name,result,mask]+=1
                    if mask.bit_count()>1:
                        multi.append([row[0],row[1],row[7],row[8],name,result,mask,row[4],row[5],row[6]])
            check(sum(counts.values())==sum(x[3] for x in totals),'缺失')
            tally.update(counts)
            summary[f.parent.name]=dict(coverage=[list(x[:4]) for x in totals],masks=[[*k,n] for k,n in sorted(counts.items())])
    coverage={name:{field:overall[name,field] for field in ('rows','located')} for name in ('assets','liabilities','equity')}
    for name,x in coverage.items():
        check(x['rows']==3245355,'键覆盖')
        x['without_single_value']=x['rows']-x['located']
        x['flags']={f:sum(n for (c,_,mask),n in tally.items() if c==name and mask&(1<<j)) for j,f in enumerate(FLAGS)}
    check(sum(x['located'] for x in coverage.values())==1737341 and len({tuple(x[:5]) for x in multi})==len(multi),'证据总数')
    expected={tuple(x[c] for c in ('ticker','dimension','date','reportperiod')) for x in read(PROOF)['simultaneous']}
    check(len(expected)==20 and expected<={tuple(x[:4]) for x in multi if x[4]=='assets' and x[6]&17==17},'日期和币种')
    additional=Counter()
    for (field,result,mask),n in tally.items():
        if mask&16 and result!='DIFFERENT_UNIT':additional[field]+=n
    report=dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,source=sha(PROOF),parts=parts,
       flags=FLAGS,summary=summary,coverage=coverage,additional_unit=dict(additional),overlap=sorted(multi),
       columns=['ticker','dimension','date','reportperiod','field','primary','mask','accession','pack','num_line'],eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,report),coverage,additional,len(multi))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
