"""Reconstruct seven daily fundamentals using a fixed, same-vendor diagnostic, never a release feed."""
import argparse
import csv
from collections import Counter
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import tempfile
from center import M,V,guard,read,sha,external_output_lock,check
from evidence import save_new,acquisition
from governance import WORK,PLAN,QUEUE,RULE
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'每日基本面逐值'/sha(SCRIPT)[:16]
FIELDS='marketcap ev pb ps pe evebit evebitda'.split()
RAW='sharesbas sharefactor debtusd cashnequsd equityusd revenueusd netinccmnusd ebitusd ebitdausd'.split()
STATUS=['EXACT','INSIDE_DISPLAY','TIE','OUTSIDE','NOT_REPORTED','NO_SAME_DAY_PRICE','NO_ART',
        'BAD_SHARES','MISSING_NET_DEBT','NO_DENOMINATOR','ZERO_DENOMINATOR','INVALID_PRICE']
POLICY={
'目标':'独立按公式解释 D006 七项数值，区分缺输入、显示精度和数值差异。不得把同源重算计为独立核实。',
'范围':'全部 D006 行、全部年份。D003 同日拆股调整收盘，D005 ART 最晚申报日期不晚于观察日期。单列同日和旧报告。不得取重述版或未来报告。',
'业务边界':'仅比较供应商内部数值。相同代码不是永久身份，申报日不是已验证公开时刻，使用同日申报仅为诊断。主档变更、多类股、退市和复权待原件核对。',
'输入':'锁定字段定义、每日表、证券行情和原始披露滚动十二个月财报全部分区。禁止用供应商派生市值代替输入。',
'输出':'每个观察键、报告申报日和期间、同日与报告顺序标记、逐字段复算状态和全部输入摘要。按键回查原始精度。',
'判断规则':'M=close×sharesbas×sharefactor。E=M+debtusd−cashnequsd。市值、企业价值按百万美元，PB、PS、PE 分母为权益、营收、普通股净利润美元值，EV 比率用 EBIT、EBITDA 美元值。无分母、零、不可比与缺值分别记录。',
'核验依据':'D001 原文字典，D006、D003 及 D005 年度输入，核非空唯一键和原始数值精度。分开评价数值、身份和时点。',
'容差':'十进制转整数，价格四位及股数因子八位，结果不预先取整。严格相等、距所报值不足 0.05、等于 0.05、超过 0.05 分列。该窗口只解释一位小数的显示范围，不代表供应商舍入规则或通过。',
'异常分类':'空白、零分母、欠缺股数、无原始滚动期间、无同日报价、显示边界、不同值、公告同日及报告期回退。既有负数不取绝对值替代。',
'修复方法':'原始披露及可见时点、股份变化生效日、币种、股类和价格复权查明后再按影响区间复核。',
'修复边界':'禁止用最接近的报告、比例或最近交易日填补，原始值与已知例外不覆盖。业务日期不相符的身份关联不得发布。',
'关联影响':'Q03、Q06、Q08、Q10、Q11、Q13、Q14、Q15 和 Q21。只记录 Q15 部分线索。',
'独立验收':'按原包重核关键字段及时间候选，独立重建区间和整数公式。包括同日、非正股数、分母零、负数、空白、边界、科学计数和无报价。',
'失败恢复':'逐年原子提交，复用前验证原件、任务绑定与结果摘要，未完成的临时目录不作为证据。',
'完成条件':'逐项行数对账，保留全部不一致与缺证，按身份及时点重新验证后另外验收。不通过本步骤授予资格。',
'持续维护':'公式、原始披露、汇率、交易日、股份或复权口径有变时重检受影响报告至下一次披露及相关历史。'}

def by_year(files):
    out={}
    for path in files:
        y=re.search(r'/year=(\d{4})/',path)[1]
        check(y not in out,'multiple partitions in year')
        out[y]=path
    return out

def source():
    guard(OUT,10<<30)
    proof=acquisition()['tables']
    inputs={t:checked_manifest(t,proof) for t in ['daily','fundamentals','stocks','descriptions']}
    plan=read(PLAN)
    check(sha(QUEUE)==plan['artifacts'][QUEUE.name],'queue')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs={r['input']:r for r in csv.DictReader(f) if r['parent']=='Q15' and r['dataset']=='daily'}
    check(set(jobs)==set(inputs['daily']) and all(j['expected_sha256']==inputs['daily'][p] and
          j['snapshot']==V and j['version']==RULE for p,j in jobs.items()),'tasks')
    with connect() as d:
        d.read_parquet(list(inputs['descriptions']),hive_partitioning=False).create_view('defs')
        definitions=[list(r) for r in d.execute("""select "table",indicator,unittype,description from defs
         where "table"='daily' or ("table"='stocks' and indicator='close') or
         ("table"='fundamentals' and indicator in (select unnest(?))) order by 1,2""",[RAW+['dimension','date','reportperiod','price']]).fetchall()]
        units={r[1]:r[2] for r in definitions if r[0]=='daily'}
        check(all(units[k]==('USD millions' if k in FIELDS[:2] else 'ratio') for k in FIELDS),'dictionary')
    return dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),queue=sha(QUEUE),version=RULE,snapshot=V,
       codes=STATUS,fields=FIELDS,inputs=inputs,jobs=jobs,definitions=definitions,
       expected=proof['daily']['rows'],formula='D006-ART-close-r1')

def check_scales(d,rel,col,decimals):
    # Ordinary decimals are bounded before casting. Verify exponential literals individually.
    bad=d.execute(f"""select distinct {col},cast({col} as decimal(32,{decimals})) from {rel}
        where not regexp_full_match({col},'[0-9]+([.][0-9]{{1,{decimals}}})?')""").fetchall()
    check(all(v and Decimal(v)==num for v,num in bad),'scale or invalid '+col)

def prepare(d,cfg):
    d.read_parquet(list(cfg['inputs']['fundamentals']),hive_partitioning=False).create_view('funding')
    d.execute("create temp view art as select * from funding where dimension='ART'")
    check_scales(d,'art','sharefactor',8)
    check(not d.execute("select 1 from art where ticker='' or date='' or reportperiod='' or date<reportperiod limit 1").fetchone(),'ART keys')
    check(not d.execute("select 1 from art group by ticker,date having count(*)!=1 limit 1").fetchone(),'ART duplicate')
    cols=','.join(f"nullif({v},'')::bigint as {v}" for v in RAW if v!='sharefactor')
    checks=' or '.join(f"not regexp_full_match({v},'-?[0-9]+|')" for v in RAW if v!='sharefactor')
    check(not d.execute(f'select 1 from art where {checks} limit 1').fetchone(),'financial integer')
    d.execute(f"""create temp table filings as select ticker,date::date as filed,reportperiod::date as period,
          (reportperiod < max(reportperiod) over(partition by ticker order by date rows between unbounded preceding and 1 preceding)) is true as regressed,
          (sharefactor::decimal(28,8)*100000000)::bigint as sf,{cols} from art""")

def formula(name,num,den,net=False):
    stock='event10' if name=='ev' else name+'10'
    residual=f"abs({stock}::hugeint*({den})-10::hugeint*{num})*2"
    factor=f'abs({den})'
    return f"""(case when {stock} is null then 4 when px is null then 5 when px<=0 then 11
            when filed is null then 6 when sharesbas is null or sharesbas<=0 or sf is null or sf<=0 then 7
            {'when ent is null then 8' if net else ''}
            when ({den}) is null then 9 when ({den})=0 then 10
            when {residual}=0 then 0 when {residual}<{factor} then 1
            when {residual}={factor} then 2 else 3 end)::utinyint as {name}"""

def output_columns():
    money='1000000000000000000::hugeint'
    return ','.join([formula('marketcap','cap',money),formula('ev','ent',money,True)]+[
        formula(k,'ent' if i>=3 else 'cap',v+'::hugeint*1000000000000',i>=3)
        for i,(k,v) in enumerate(zip(FIELDS[2:],RAW[4:],strict=True))])

def build(d,year,day,stock,path):
    d.read_parquet(day,hive_partitioning=False).create_view('obs',replace=True)
    d.read_parquet(stock,hive_partitioning=False).create_view('pxs',replace=True)
    check_scales(d,'pxs','close',4)
    for table in ['obs','pxs']:
        check(not d.execute(f"""select 1 from {table} where ticker='' or ticker is null or date is null or
             date::date::varchar!=date or left(date,4)!=? limit 1""",[year]).fetchone(),'year or key')
        check(not d.execute(f'select 1 from {table} group by ticker,date having count(*)>1 limit 1').fetchone(),'duplicate')
    check(not d.execute("select 1 from obs where "+' or '.join(
        f"not regexp_full_match({k},'-?[0-9]+([.][0-9])?|')" for k in FIELDS)+" limit 1").fetchone(),'display scale')
    values=','.join(f"(nullif(o.{v},'')::decimal(17,1)*10)::bigint as "+('event10' if v=='ev' else v+'10') for v in FIELDS)
    d.execute(f"""create or replace temp table reconciled as
          with prices as (select o.ticker,o.date::date as trade_day,(s.close::decimal(28,4)*10000)::hugeint as px,{values}
                  from obs o left join pxs s using(ticker,date)),
          paired as (select p.*,f.* exclude(ticker) from prices p asof left join filings f
                  on p.ticker=f.ticker and p.trade_day>=f.filed),
          dollars as (select *,sharesbas::hugeint*sf*px as cap from paired),
          amounts as (select *,cap+(debtusd::hugeint-cashnequsd)*1000000000000 as ent from dollars)
          select ticker,trade_day,filed,period,regressed,(trade_day=filed) is true as same_day,px is null as no_price,
          {output_columns()} from amounts""")
    d.execute(f"copy (select * from reconciled order by ticker,trade_day) to '{path}' (format parquet,compression zstd)")
    d.read_parquet(str(path)).create_view('saved',replace=True)
    for a,b in [('saved','reconciled'),('reconciled','saved')]:
        check(not d.execute(f'select * from {a} except all select * from {b} limit 1').fetchone(),'writeback')
    check(not d.execute("select 1 from saved where filed>trade_day or period>filed").fetchone(),'future')
    total=d.execute('select count(*) from obs').fetchone()[0]
    row=d.execute('select count(*),countif(same_day),countif(regressed),countif(no_price),countif(filed is null) from saved').fetchone()
    stats=dict(zip(['rows','same_day','regressed','no_price','no_filing'],row))
    check(stats['rows']==total>0,'rows')
    counters={k:{STATUS[i]:n for i,n in d.execute(f'select {k},count(*) from saved group by 1 order by 1').fetchall()} for k in FIELDS}
    check(all(sum(c.values())==total for c in counters.values()),'codes')
    return stats,counters

def run(requested):
    cfg=source()
    OUT.mkdir(parents=True,exist_ok=True)
    binding=save_new(OUT/'范围.json',cfg)
    daily=by_year(cfg['inputs']['daily'])
    prices=by_year(cfg['inputs']['stocks'])
    check(set(requested)<=set(daily) and set(daily)<=set(prices),'year')
    parts={}
    totals=Counter()
    counts={k:Counter() for k in FIELDS}
    with connect() as d:
        prepare(d,cfg)
        for y,day in sorted(daily.items()):
            final=OUT/y
            if requested and y not in requested and not final.exists():
                continue
            receipt=final/'回读.json'
            guard(final,8<<30)
            if not final.exists():
                with tempfile.TemporaryDirectory(dir=OUT) as temp:
                    f=Path(temp)/'每日核对.parquet'
                    stats,groups=build(d,y,day,prices[y],f)
                    check(sha(SCRIPT)==cfg['program'] and sha(Path(day))==cfg['inputs']['daily'][day] and
                          sha(Path(prices[y]))==cfg['inputs']['stocks'][prices[y]],'input drift')
                    save_new(f.parent/receipt.name,dict(binding=binding,id=cfg['jobs'][day]['id'],year=y,price=prices[y],
                        daily=day,sha256=sha(f),stats=stats,groups=groups,eligible=False))
                    Path(temp).rename(final)
                    print(y,stats,groups['marketcap'],flush=True)
            record=read(receipt)
            check(record['binding']==binding and record['id']==cfg['jobs'][day]['id'] and record['year']==y and
                  sha(final/'每日核对.parquet')==record['sha256'] and record['eligible'] is False,'receipt')
            totals.update(record['stats'])
            for field,group in record['groups'].items():
                counts[field].update(group)
            parts[y]=sha(receipt)
    if set(daily)==set(parts):
        check(totals['rows']==cfg['expected'],'whole coverage')
    tag=hashlib.sha256(json.dumps(parts,sort_keys=True).encode()).hexdigest()[:16]
    result=OUT/('逐年汇总-'+tag+'.json')
    print(result,save_new(result,dict(binding=binding,parts=parts,stats=dict(totals),groups={k:dict(v) for k,v in counts.items()},
         missing=sorted(set(daily)-set(parts)),eligible=False)),len(parts),dict(totals))

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('year',nargs='*')
    with external_output_lock(M/'每日基本面逐值.lock'):
        run(p.parse_args().year)
