"""Freeze and check all three acquired Kibot series. Never copy the request URL."""
import csv
import datetime
import hashlib
import io
import json
import os
import re
import tempfile
from collections import Counter
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from center import B, V, M, O, check, guard, sha, read, external_output_lock, ROOT
from governance import RULE, WORK, PLAN
from evidence import acquisition, save_new
from normalize import connect

BRANCH = B.parent/'纳斯达克免费数据获取_2026-11-30'
LEDGER = BRANCH/'price_manifest.jsonl'
MODES = {'split':('0','1'),'full':('0','0'),'raw':('1','0')}
RULES = {
    '目标':'审查独立行情样本的原始文件、调整方式及数值异常，定位不能充当参考的记录',
    '范围':'本机已获授权 Kibot 文件清单内全部代码、请求口径、全部日期。未下载范围单列。',
    '业务边界':'三个请求口径属于同一来源。代码匹配及请求参数不能证明同一证券、实际复权执行或同一收盘定义。',
    '输入':'Kibot 原始六列 CSV 与批次清单、原 split 候选表、Sharadar 数据版本',
    '输出':'按来源文件哈希、日期和行号回查的收盘价、零量和数值异常索引，按口径记录覆盖',
    '判断规则':'日期唯一，OHLC 正数，开收不越界，量非负，分开记录非整数和零量。复核原回执每一文件。',
    '核验依据':'原始文件摘要及请求口径，按字段精确解析，独立于第一版价格对比逻辑',
    '容差':'按源十进制精度核查，不用相对差阈值证明一致。精度不足无法原样存储时停止。',
    '异常分类':'空、非正价格、越界或负量不作有效价格对照。非整数及无量单列，缺失不使用别的序列填补。',
    '修复方法':'核实来源、交易日历、证券连续性和供应商调整基准，保留所有口径差异',
    '修复边界':'仅在授权材料内部处理，不访问认证地址，不自动改动原始行情',
    '关联影响':'Q06、Q07、Q08、交易资格和后续复权，禁止将对比结果直接当作正式研究数据',
    '独立验收':'对照已有逐文件批次统计，原始收盘与旧 split 缓存逐键另核，含正常、非正、越界和极小数测试',
    '失败恢复':'一次完成一个口径，逐文件绑定。复用需校验摘要、代码和实物。失败保留已验证口径。',
    '完成条件':'回执、行数、日期和异常数一致且可复读。未验证交易身份前无正式资格。',
    '持续维护':'文件、口径、版本或授权变化时保留旧证据，重新生成受影响的对照范围',
}


def inventory():
    check(LEDGER.resolve().is_relative_to(ROOT),'ledger off-volume')
    records = {}
    with LEDGER.open() as stream:
        for line in stream:
            row = json.loads(line)
            records[row['adjustment_mode'],row['symbol']] = row
    check({m for m,_ in records}==set(MODES),'mode drift')
    expected = {}
    for (mode,symbol),r in sorted(records.items()):
        check(r['status']=='downloaded' and r['http_status']==200 and re.fullmatch('[A-Z]+',symbol),'download')
        loc = urlsplit(r['url'])
        args = parse_qs(loc.query)
        check(loc.scheme=='https' and loc.hostname=='api.kibot.com' and args['symbol']==[symbol]
              and args['action']==['history'] and args['interval']==['daily'],'request identity')
        flags = tuple(args.get(key,['0']) for key in ('unadjusted','splitadjusted'))
        check(flags==tuple([flag] for flag in MODES[mode]),'request mode')
        check(r['duplicate_dates']==0 and r['monotonic'] and r['timestamp_semantics']=='session_date_America/New_York_not_publication_time','order')
        path = BRANCH/'raw/kibot'/mode/(symbol+'.csv')
        check(path.resolve().is_relative_to(ROOT) and path.resolve()==Path(r['path']).resolve(),'path')
        expected.setdefault(mode,{})[symbol] = {k:r[k] for k in
            ('sha256','bytes','rows','first_date','last_date','ohlcv_invalid_rows','zero_volume_rows',
             'downloaded_at_utc','timestamp_semantics','identity_status','license_status')}
    for mode in MODES:
        actual = {p.stem for p in (BRANCH/'raw/kibot'/mode).glob('*.csv')}
        check(actual==set(expected[mode])==set(expected['split']),'file coverage '+mode)
    return expected


def flags(start,high,low,end,size):
    return (int(min(start,high,low,end)<=0) | (int(low>min(start,end) or high<max(start,end))<<1) |
            (int(size<0)<<2) | (int(size!=size.to_integral_value())<<3) | (int(size==0)<<4) |
            (int(high>low)<<5) | (int(start!=end)<<6))


def regression():
    for row,bits in [('1 1 1 1 0',16),('1 2 1 2 5',96),('0 0 0 0 0',17),('1 1 1 2 -1',70),
                     ('1 1 1 1 1.19e-17',8),('2 2 1 1 0',112)]:
        check(flags(*map(Decimal,row.split()))==bits,'Kibot control')


def extract(mode,items,output):
    stats = Counter()
    histogram = Counter()
    with output.open('x',buffering=2**20) as sink:
        for index,(symbol,item) in enumerate(items.items()):
            if index%500==0:
                guard(output,2<<30)
            raw = (BRANCH/'raw/kibot'/mode/(symbol+'.csv')).read_bytes()
            check(len(raw)==item['bytes'] and hashlib.sha256(raw).hexdigest()==item['sha256'],'CSV drift '+symbol)
            rows = csv.reader(io.StringIO(raw.decode('utf-8-sig')),strict=True)
            prior = first = ''
            bad = zero = n = 0
            for n,row in enumerate(rows,1):
                mm,dd,yyyy = row[0].split('/')
                day = datetime.date(int(yyyy),int(mm),int(dd)).isoformat()
                if day<=prior:
                    raise ValueError('duplicate or unordered session')
                first = first or day
                prior = day
                o,h,l,c,v = map(Decimal,row[1:])
                if not (o.is_finite() and h.is_finite() and l.is_finite() and c.is_finite() and v.is_finite()):
                    raise ValueError('non-finite vendor values')
                if c.as_tuple().exponent < -12 or abs(c)>=10**24:
                    raise ValueError('precision beyond storage')
                bit = flags(o,h,l,c,v)
                bad += int(bool(bit&15))
                zero += int(bool(bit&16))
                histogram[bit]+=1
                sink.write(f'{symbol}\t{day}\t{n}\t{row[4]}\t{bit}\n')
            observed = (n,first,prior,bad,zero)
            expected = tuple(item[k] for k in ('rows','first_date','last_date','ohlcv_invalid_rows','zero_volume_rows'))
            check(expected==observed,'manifest discrepancy '+mode+' '+symbol)
            stats.update(dict(rows=n,files=1,invalid=bad,zero=zero))
            if (index+1)%1000==0:
                print(mode,index+1,stats['rows'],flush=True)
    return dict(stats),{str(bit):count for bit,count in sorted(histogram.items())}


def build(mode,items,out,binding):
    receipt = out/(mode+'.json')
    file = out/(mode+'.parquet')
    if receipt.exists():
        cached = read(receipt)
        check(cached['binding']==binding and cached['sha256']==sha(file),'index drift')
        for symbol,item in items.items():
            check(sha(BRANCH/'raw/kibot'/mode/(symbol+'.csv'))==item['sha256'],'cached source')
        return sha(receipt)
    with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as temp:
        stream = Path(temp)/'raw.tsv'
        stats,hist = extract(mode,items,stream)
        guard(out,2<<30)
        tmp = file if file.exists() else Path(temp)/'data.parquet'
        with connect() as db:
            db.execute(f"""create temp table raw as select * from read_csv('{stream}',header=false,
                       auto_detect=false,delim='\t',columns={{'ticker':'varchar','date':'varchar',
                       'ordinal':'integer','ref_close':'decimal(36,12)','flags':'usmallint'}})""")
            if not tmp.exists():
                db.execute(f"copy (select * from raw order by ticker,date) to '{tmp}' (format parquet,compression zstd)")
            db.read_parquet(str(tmp),hive_partitioning=False).create_view('saved')
            check(db.sql('select count(*),count(distinct(ticker,date)) from saved').fetchall()
                  ==[(stats['rows'],stats['rows'])],'key count')
            for a,b in [('raw','saved'),('saved','raw')]:
                check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'index contents')
            check(hist=={str(k):v for k,v in db.sql('select flags,count(*) from saved group by 1').fetchall()},'classification')
        if tmp!=file:
            os.replace(tmp,file)
    return save_new(receipt,dict(binding=binding,mode=mode,file=str(file),sha256=sha(file),counts=stats,histogram=hist))


def main():
    regression()
    proof = acquisition()['tables']
    source_hash = sha(LEDGER)
    code = sha(Path(__file__))
    out = WORK/'行情参照'/('Kibot-'+code[:16])
    guard(out,4<<30)
    out.mkdir(parents=True,exist_ok=True)
    inventory_data = inventory()
    binding = save_new(out/'规则与范围.json',dict(version=RULE,plan=sha(PLAN),snapshot=V,program=code,
         rule=RULES,sources=inventory_data,ledger=source_hash,tests=6,
         target={t:proof[t] for t in ('stocks','funds')},source_url='https://www.kibot.com/api/history-request.html',
         bits=dict(nonpositive=1,range=2,negative=4,fractional=8,zero=16,nonflat=32,changed=64)))
    receipts = {mode:build(mode,inventory_data[mode],out,binding) for mode in MODES}
    check(sha(LEDGER)==source_hash and sha(Path(__file__))==code,'input drift')
    path = out/'核对索引.json'
    digest = save_new(path,dict(binding=binding,receipts=receipts,formal=False))
    print(path,digest,[read(out/(m+'.json'))['counts'] for m in MODES])


if __name__=='__main__':
    guard()
    with external_output_lock(M/'Kibot参照.lock'):
        main()
