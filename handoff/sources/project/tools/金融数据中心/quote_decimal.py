"""Q07 raw path. Classify original ZIP records with Decimal before reading Parquet."""
import csv
import datetime
import io
import os
import sys
import tempfile
import zipfile
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path

from center import V, M, guard, check, sha, read, external_output_lock
from governance import RULE, WORK, PLAN, SNAP, QUEUE, FIELDS
from evidence import acquisition, save_new
from normalize import connect

BITS = dict(non_numeric=1, nonpositive_price=2, negative_volume=4, invalid_range=8,
            zero_volume=16, nonflat=32, different_open_close=64, subunit_volume=128,
            fractional_volume=256)
RULES = {
    '目标':'逐键核实 OHLCV 值域和空值，区分零量、非整数、日内区间和缺失',
    '范围':'D003 与 D004 的原始全量记录和全部年度分区，分别处理股票、基金等产品',
    '业务边界':'零成交日不证明停牌、可成交或错误。按供应商拆股及股票股利调整口径允许正数小于一。指数单列。',
    '输入':'冻结 ZIP、原始字段字典、键和分区任务清单。禁止从旧告警反推分类。',
    '输出':'每一原包主键的数值状态位、分区计数及哈希。缺少独立来源的状态不升级。',
    '判断规则':'价格和两种收盘价须为有限正数，最低不高于开收且最高不低于开收。成交量非负，零量、正小数和开收不同单列。',
    '核验依据':'以字段定义逐项比较，独立重放原包并对照标准表，成交状态还须外部日行情和历史身份',
    '容差':'原始 CSV 使用 Decimal，不转整数股数，不对极小正数取整。两条路径判定不一致即停止。',
    '异常分类':'非数、负量、价格或区间错误保留冲突。零量按价格形态和产品细查，未核实不授予使用资格。',
    '修复方法':'先查报价、拆股、价格精度、停牌及原始量。按口径和版本定位后另立更正。',
    '修复边界':'不得将零量改空、补前收、强制取整或把有价记录当作真实成交证明',
    '关联影响':'Q05、Q06、Q07、Q08、Q19、历史资格和流动性，不启动交易或因子',
    '独立验收':'Python 原始文本十进制与分区 SQL 的逐键状态双向核对，另查旧标记及反例',
    '失败恢复':'已完成分区不改写，按文件哈希及原包重新验证，偏差停止对应版本登记',
    '完成条件':'实际核对键数等于任务分母，状态与证据范围明确。仅完成数值分类不发布。',
    '持续维护':'数据、定义或算法变化生成新版本，重核相关分区与下游使用条件',
}
HEADER = ['ticker','date','open','high','low','close','volume','closeadj','closeunadj','lastupdated']


def classify(values):
    try:
        start, high, low, end, size, adjusted, plain = map(Decimal,values)
    except InvalidOperation:
        return 1
    if not (start.is_finite() and high.is_finite() and low.is_finite() and end.is_finite()
            and size.is_finite() and adjusted.is_finite() and plain.is_finite()):
        return 1
    result = 0
    if start<=0 or high<=0 or low<=0 or end<=0 or adjusted<=0 or plain<=0:
        result |= 2
    if size<0:
        result |= 4
    if not (low<=start<=high and low<=end<=high):
        result |= 8
    if not size:
        result |= 16
    if high>low:
        result |= 32
    if start!=end:
        result |= 64
    if 0<size<1:
        result |= 128
    if size>0 and size!=size.to_integral_value():
        result |= 256
    return result


def examples():
    tests = [('1 1 1 1 0 1 1',16),('1 2 1 2 0 1 1',112),
             ('1 2 1 1 0 1 1',48), ('1 1 1 1 1.19e-17 1 1',384),
             ('1 1 1 1 3.125 1 1',256),('2 2 1 3 -1 1 1',108),
             ('1 1 1 1 100 0 1',2),('1 1 1 NaN 1 1 1',1),
             ('1 1 1 1 1 inf 1',1),('1 1 1 1 1 1 1',0)]
    for text, expected in tests:
        check(classify(text.split())==expected,'decimal regression')
    check(classify(['1','1','1','1','','1','1'])==1,'empty volume')
    return len(tests)+1


def run(table):
    check(table in ('stocks','funds'),'table')
    proof = acquisition()['tables'][table]
    item = read(SNAP)[table]
    archive = Path(item['path'])
    check(item['fields']==HEADER and item['pk']==HEADER[:2] and sha(archive)==proof['sha256'],'source')
    plan = read(PLAN)
    check(all(sha(p)==plan['artifacts'][p.name] for p in (FIELDS,QUEUE)),'rules drift')
    fields = [x for x in read(FIELDS) if x['table']==table]
    check(any(x['field']=='volume' and 'adjusted for stock splits' in x['source']['description']
              for x in fields),'volume basis')
    with QUEUE.open(encoding='utf-8-sig') as f:
        units = [r for r in csv.DictReader(f) if r['dataset']==table and r['parent']=='Q07']
    years = [Path(j['input']).parent.name.removeprefix('year=') for j in units]
    check(years and len(years)==len(set(years)) and all(y.isdigit() for y in years),'year list')
    program = sha(Path(__file__))
    out = WORK/'行情数值'/table/('原包-'+program[:16])
    guard(out,5<<30)
    out.mkdir(parents=True,exist_ok=True)
    binding = save_new(out/'规则与范围.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),archive=proof,
                 tasks=units,fields=fields,program=program,rule=RULES,bits=BITS,tests=examples()))
    receipt = out/'十进制重放.json'
    if receipt.exists():
        prior = read(receipt)
        check(prior['binding']==binding and prior['rows']==proof['rows'] and set(prior['groups'])==set(years)
              and all(sha(out/(y+'.parquet'))==prior['groups'][y]['sha256'] for y in years),'prior output')
        print(receipt,sha(receipt),'verified reuse')
        return
    counts = {y:Counter() for y in years}
    with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
        staging = Path(tmp)
        streams = {y:(staging/(y+'.tsv')).open('x',buffering=1<<19) for y in years}
        try:
            with zipfile.ZipFile(archive) as z,z.open(z.namelist()[0]) as raw:
                check(len(z.namelist())==1,'members')
                source = csv.reader(io.TextIOWrapper(raw,encoding='utf-8-sig',newline=''),strict=True)
                check(next(source)==HEADER,'header')
                for n,row in enumerate(source,1):
                    if len(row)!=10:
                        raise ValueError('column count')
                    symbol,day = row[0],row[1]
                    if not symbol or any(c in symbol for c in '\t\r\n') or datetime.date.fromisoformat(day).isoformat()!=day:
                        raise ValueError('key')
                    year = day[:4]
                    flags = classify(row[2:9])
                    streams[year].write(f'{symbol}\t{day}\t{flags}\n')
                    counts[year][flags] += 1
                    if n%2500000==0:
                        guard(staging,1<<30)
                        print(table,n,flush=True)
        finally:
            for f in streams.values():
                f.close()
        check(n==proof['rows'] and sha(archive)==proof['sha256'],'ZIP coverage')
        groups = {}
        with connect() as db:
            for year in sorted(years):
                path = out/(year+'.parquet')
                guard(path)
                temp = path if path.exists() else staging/(year+'.parquet')
                db.execute(f"""create or replace temp table parsed as select * from read_csv('{streams[year].name}',
                    header=false,delim='\t',quote='',auto_detect=false,
                    columns={{'ticker':'VARCHAR','date':'VARCHAR','flags':'USMALLINT'}})""")
                check(dict(db.sql('select flags,count(*) from parsed group by 1').fetchall())==counts[year],'encoding')
                if not temp.exists():
                    db.execute(f"copy (select * from parsed order by ticker,date) to '{temp}' (format parquet,compression zstd)")
                db.read_parquet(str(temp),hive_partitioning=False).create_view('saved',replace=True)
                for a,b in (('parsed','saved'),('saved','parsed')):
                    check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'readback')
                if temp!=path:
                    os.replace(temp,path)
                groups[year]=dict(sha256=sha(path),rows=sum(counts[year].values()),
                                  flags={str(k):v for k,v in sorted(counts[year].items())})
    check(sha(Path(__file__))==program and sum(x['rows'] for x in groups.values())==n,'scope changed')
    digest=save_new(receipt,dict(binding=binding,rows=n,groups=groups,source=proof['sha256'],program=program))
    print(receipt,digest,n)


if __name__=='__main__':
    guard()
    check(len(sys.argv)==2 and sys.argv[1] in ('funds','stocks'),'expected funds or stocks')
    with external_output_lock(M/('行情原包-'+sys.argv[1]+'.lock')):
        run(sys.argv[1])
