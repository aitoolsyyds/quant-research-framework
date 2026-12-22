"""Measure amount conventions in D009 without assuming instrument units or changing values."""
from collections import Counter
import csv
from decimal import Decimal, ROUND_HALF_UP
import io
from pathlib import Path
import zipfile

from center import M,V,check,external_output_lock,guard,read,sha
from evidence import acquisition,save_new
from governance import PLAN,RULE,SNAP,FIELDS,WORK
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'内部人金额单位'/sha(SCRIPT)[:16]
RULES={
    '目标':'对照金额字典与原始股数、单价、金额的数量关系，核实风险范围。',
    '范围':'D009 全体主键，逐年、取得或处置类别切分，空值和零分列。',
    '业务边界':'数量关系只作诊断，不证明币种、成交事实或衍生品合约乘数。负数绝对值仅用于比较量级。',
    '输入':'D009 原始 ZIP、标准化分区和冻结字段字典。',
    '输出':'金额缺失、零和非零，数量或单价缺证，精确一致、整元一致及百万保留一位一致数。',
    '判断规则':'在金额非零、股数非零、单价非空时比较原单位、整元及百万一位小数三种假设，保留异常各类。',
    '核验依据':'原始 ZIP 使用 Decimal，标准化分区用 DuckDB 定点数。独立算法同一上游。',
    '容差':'取最近整数和最接近十万的半入规则仅用于量纲假设，精确一致另列。',
    '异常分类':'定义与实际疑似冲突记 E 线索，不因频率确认正确；单价缺失、证券类别和币种不明待核。',
    '修复方法':'对应原始申报、脚注和发行人类别，核对成交总额、转换价和申报单位。',
    '修复边界':'不改原金额、符号、价格或字段字典，不由多数或固定倍数补值。',
    '关联影响':'Q17、Q21、Q22 及后续金额门槛，单位未核不授权使用。',
    '独立验收':'原始包和分区两种实现逐组逐项相等，非零和零的边界样本另测。',
    '失败恢复':'只复用内容哈希与规则一致的原包核对结果，分区复查失败不得签发。',
    '完成条件':'全部行纳入统计且分组完全对账，只确认数值关系。',
    '持续维护':'新字段定义、计量方式或更正版本需重查所有相关数据。'}
METRICS=('rows','missing_amount','zero_amount','nonzero_amount','missing_price_or_zero_qty',
         'testable','negative_price','exact_magnitude','whole_unit','million_1dp','neither')

def hypothesis(qty,price,amount):
    size=abs(Decimal(qty)*Decimal(price))
    original=Decimal(amount)
    return (size==original,size.to_integral_value(rounding=ROUND_HALF_UP)==original,
            size.quantize(Decimal('1E5'),rounding=ROUND_HALF_UP)==original*1000000)

def replay(path):
    res={}
    fields=read(SNAP)['insiders']['fields']
    with zipfile.ZipFile(path) as archive,archive.open(archive.namelist()[0]) as stream:
        rows=csv.reader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline=''),strict=True)
        check(next(rows)==fields and [fields[i] for i in (1,9,12,14,15)]==
            ['date','securityadcode','transactionshares','transactionpricepershare','transactionvalue'],'fields')
        for i,row in enumerate(rows):
            if i%1000000==0:
                guard(OUT)
            check(len(row)==len(fields),'raw width')
            group=row[1][:4]+'/'+row[9]
            if group not in res:
                res[group]=Counter(dict.fromkeys(METRICS,0))
            stats=res[group]
            stats['rows']+=1
            q,p,a=row[12],row[14],row[15]
            if not a:
                stats['missing_amount']+=1
            elif not Decimal(a):
                stats['zero_amount']+=1
            else:
                stats['nonzero_amount']+=1
                if not p or not Decimal(q):
                    stats['missing_price_or_zero_qty']+=1
                    continue
                stats['testable']+=1
                stats['negative_price']+=int(Decimal(p)<0)
                exact,whole,million=hypothesis(q,p,a)
                stats['exact_magnitude']+=int(exact)
                stats['whole_unit']+=int(whole)
                stats['million_1dp']+=int(million)
                stats['neither']+=int(not (whole or million))
    return res

def run():
    guard(OUT,2<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    tables=acquisition()['tables']
    files=checked_manifest('insiders',tables)
    raw=Path(read(SNAP)['insiders']['path'])
    check(sha(raw)==tables['insiders']['sha256'] and sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name],'binding')
    definition,=[x['source']['description'] for x in read(FIELDS) if x['table']=='insiders' and x['field']=='transactionvalue']
    check('USD millions to 1 decimal place' in definition,'unit definition changed')
    cfg=dict(plan=sha(PLAN),version=RULE,snapshot=V,rule=RULES,program=sha(SCRIPT),raw=sha(raw),files=files,
             definition=definition,fields=sha(FIELDS),expected=tables['insiders']['rows'])
    policy=save_new(OUT/'规则与范围.json',cfg)
    check(hypothesis('-3','-0.50','2')==(False,True,False) and
          hypothesis('3','500000','1.5')==(False,False,True) and
          hypothesis('-3','40','120')==(True,True,False),'thresholds')
    independent=OUT/'原包计算.json'
    if not independent.exists():
        save_new(independent,dict(policy=policy,groups=replay(raw)))
    result=read(independent)
    check(result['policy']==policy,'raw check version')
    with connect() as db:
        db.read_parquet(list(files),hive_partitioning=False).create_view('vendor')
        rows=db.sql("""with original as (
            select left(date,4)||'/'||securityadcode grp,
              nullif(transactionshares,'')::decimal(14,0) q,
              nullif(transactionpricepershare,'')::decimal(24,10) p,
              nullif(transactionvalue,'')::decimal(18,0) a from vendor),
            calculations as (select *,a<>0 and p is not null and q<>0 usable,abs(q*p) mag from original),
            comparisons as (select *,round(mag,0)=a whole,round(mag,-5)=a*1000000 million from calculations)
            select grp,count(*),count(*) filter (a is null),count(*) filter (a=0),count(*) filter (a<>0),
             count(*) filter (a<>0 and (q=0 or p is null)),count(*) filter (usable),
             count(*) filter (usable and p<0),count(*) filter (usable and mag=a),
             count(*) filter (usable and whole),count(*) filter (usable and million),
             count(*) filter (usable and not (whole or million))
             from comparisons group by grp""").fetchall()
    observed={group:dict(zip(METRICS,data,strict=True)) for group,*data in rows}
    check(observed==result['groups'],'raw vs normalized amount counts')
    counts=Counter()
    for values in observed.values():
        counts.update(values)
    check(counts['rows']==cfg['expected']==sum(counts[k] for k in ('missing_amount','zero_amount','nonzero_amount'))
          and counts['nonzero_amount']==counts['testable']+counts['missing_price_or_zero_qty']
          and sha(SCRIPT)==cfg['program'] and sha(raw)==cfg['raw'],'coverage')
    save_new(OUT/'金额核对.json',dict(policy=policy,raw=sha(independent),totals=dict(counts),
        groups=observed,resolution='UNIT_REVIEW_REQUIRED',updated_rows=0,eligible=False))
    print(dict(counts))

if __name__=='__main__':
    with external_output_lock(M/'内部人金额.lock'):
        run()
