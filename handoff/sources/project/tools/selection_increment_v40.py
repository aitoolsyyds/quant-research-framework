"""V4.0 frozen development comparisons. Read-only inputs, C-grade diagnostics only."""
import csv
import hashlib
import json
import math
import os
import sys
import tempfile
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import quant_results_volume as volume

BASE = volume.ROOT / '金融数据中心/00_执行管理/V4.0五榜收益/4e52778143f50212'
OUT = volume.ROOT / '05_数据与运行支撑/研究工作台'
LONG = ('cm', 'cg', 'eq')
METHODS = LONG + ('up_r', 'down_r')
SCOPES = ('top20', 'fifth')
PINS = {
    '': ('29cf0a5622d2e8a062cb635c65389a80d3b51a2c647319e54b97879e607db1dc', '逐期对照.csv'),
    '行业与规模-3a20cf49ff98': ('75c47d4fd2d69b2b2444b02856614290fa3569c400cd7b6783f6415ade6fa8f1','历史行业及资产规模.parquet'),
    '开盘与收盘-99a1673484f6': ('c1e6a3de61ddcfd06ab495b7b4e707c1df5e2920e6aa9be79cb0bf57234eb801','逐股双时点.parquet','逐期时点.csv'),
    '长线选股归因-0af05ab3cc18': ('bc5970dd3017be31bc408a4437fe28117a4d7fbd5fafb229d50142108d808342','逐月归因.csv'),
    '权重漂移与费用-d171e338a487': ('4649fb7d189296cca42acebb56d6314880a4aa0d08159a33b55ac79cc9e3519f','逐期权重漂移.csv','分段净贡献区间.csv'),
    '全榜秩相关-acd6f178181b': ('d339d7c711bba17a3c9af25078598cb971e477b70258b3fe8d1b4d1fe638a3af','逐期秩相关.csv'),
    '五榜分层-d0c94f49eb9b': ('0cc5e79fbd8f3899fd8f1e59b45d5a7d9de1da72707d64b1f9d4c2f39cde9a21','逐期五组.csv'),
}


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def same(a, b):
    require(abs(a-b) < 1e-10, (a,b))


def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f,'sha256').hexdigest()


def inputs():
    paths = {}
    for name, (pin, *files) in PINS.items():
        root = BASE / name
        receipt = root / ('复验.json' if name else '运行回执.json')
        require(receipt.resolve()==receipt and sha(receipt)==pin, receipt)
        data = json.loads(receipt.read_text())
        require(data['grade']=='C' and data['formal'] is False, name)
        if not name:
            require(data['years']==[2015,2020] and not data['total_return_verified'], 'scope')
        for filename in files:
            p = root / filename
            require(p.resolve()==p and sha(p)==data['files'][filename], filename)
            paths[filename] = p
    return paths


def table(path, keys, count):
    with path.open() as f:
        rows = list(csv.DictReader(f))
    by_key = {tuple(r[k] for k in keys.split()):r for r in rows}
    require(len(rows)==len(by_key)==count, (path.name,len(rows),len(by_key)))
    return by_key


def validate_clock(r):
    t = [datetime.fromisoformat(r[k]) for k in ('cutoff','entry','endpoint')]
    require(all(v.utcoffset() is not None and 2015<=v.year<=2020 for v in t)
            and t[0]<t[1]<t[2] and r['d']<=t[0].date().isoformat() and r['d']>='2015-01-01'
            and [v.date().isoformat() for v in t[1:]]==[r['en'],r['ex']], 'clock')


def long_rows(paths, clocks):
    fields = ['d','sid','ticker',*LONG,'tier','size_band','sic2','scored_n','accepted','cutoff']
    data = pq.ParquetFile(paths['历史行业及资产规模.parquet']).read(columns=fields).to_pylist()
    by_key = {(r['d'],r['sid']):r for r in data}
    require(len(by_key)==len(data)==27698,'keys')
    source = pq.ParquetFile(paths['逐股双时点.parquet'])
    buckets = defaultdict(list)
    for i in range(source.num_row_groups):
        stats = source.metadata.row_group(i).column(0).statistics
        if stats and stats.min==stats.max=='short':
            continue
        part = source.read_row_group(i,columns=fields[:6]+['lane','en','ex','ret','extra'])
        for r in part.to_pylist():
            if r['lane'] != 'long':
                continue
            d = r['d'].isoformat()
            ref = clocks['cg',d]
            item = by_key.pop((r['d'],r['sid']))
            require(item['accepted']<=item['cutoff']==datetime.fromisoformat(ref['cutoff'])
                    and all(item[k]==r[k] for k in ('ticker',*LONG))
                    and all(r[k].isoformat()==ref[k] for k in ('en','ex')), 'binding')
            item['ret'],item['extra'] = r['ret'],r['extra']
            buckets[d].append(item)
    require(not by_key and len(buckets)==70,'unjoined')
    return buckets


def known(rows, field='ret'):
    return math.fsum(r[field] for r in rows if r[field] is not None)


def matching(add, drop, k, keys):
    # Allocate at most the smaller count. No pairing order depends on returns.
    cells = defaultdict(lambda: ([],[]))
    for side, rows in enumerate((add,drop)):
        for row in rows:
            cell = tuple(row[key] for key in keys)
            require(all(cell), 'empty cell')
            cells[cell][side].append(row)
    matched = complete = 0
    delta = 0.
    for x,y in cells.values():
        n = min(len(x),len(y))
        matched += n
        if n and all(a['ret'] is not None for a in x+y):
            complete += n
            delta += n*(known(x)/len(x)-known(y)/len(y))/k
    return matched,complete,delta


def swaps(rows, method, k):
    require(all(r['scored_n']==len(rows) for r in rows), 'pool size')
    for m in (method,'eq'):
        require(sorted(r[m] for r in rows)==list(range(1,len(rows)+1)), 'ranks')
    add = [r for r in rows if r['eq']<=k<r[method]]
    drop = [r for r in rows if r[method]<=k<r['eq']]
    require(len(add)==len(drop),'unbalanced swap')
    delta = (known(add)-known(drop))/k
    result = dict(k=k,changed=len(add),price_pp=100*delta,
                  missing_in=sum(r['ret'] is None for r in add),
                  missing_out=sum(r['ret'] is None for r in drop),
                  cash_gaps=sum(r['extra'] is None for r in add+drop),
                  gross_pp=100*(delta+(known(add,'extra')-known(drop,'extra'))/k))
    for label,keys in [('industry',['sic2']),('assets',['size_band']),('volume',['tier']),
                       ('joint',['sic2','size_band','tier'])]:
        match,full,gap = matching(add,drop,k,keys)
        result[label] = [match,full,100*gap]
    return result


def fees(row, bps, mode='stress', ref=None):
    # A common pool cancels exactly when comparing two selectors.
    gross = float(row['gross'])
    if ref is None:
        lo,hi = (float(row[f'{mode}_diff_{end}']) for end in ('lo','hi'))
    else:
        require(all(row[k]==ref[k] for k in ('d','scope','pool_'+mode+'_lo','pool_'+mode+'_hi')), 'pool')
        gross -= float(ref['gross'])
        lo,hi = (float(row[f'top_{mode}_{a}'])-float(ref[f'top_{mode}_{b}'])
                 for a,b in [('lo','hi'),('hi','lo')])
    require(math.isfinite(gross) and math.isfinite(lo) and math.isfinite(hi) and lo<=hi+1e-12,'cost')
    return [gross*100-bps*c/100 for c in (hi,lo)]


def windows(dates):
    yield 'all', dates
    yield 'first', dates[:len(dates)//2]
    yield 'second', dates[len(dates)//2:]
    for year in range(2015,2021):
        yield 'without_'+str(year), [d for d in dates if not d.startswith(str(year))]


def interval(values):
    return [mean(side) for side in zip(*values)]


def study(paths):
    clocks = table(paths['逐期对照.csv'],'method d',3226)
    for r in clocks.values():
        validate_clock(r)
    long = long_rows(paths,clocks)
    cost = table(paths['逐期权重漂移.csv'],'method scope d',6452)
    prior = table(paths['分段净贡献区间.csv'],'method scope segment',90)
    timing = table(paths['逐期时点.csv'],'method scope d',6452)
    style = table(paths['逐月归因.csv'],'method scope d control',2100)
    rank = table(paths['逐期秩相关.csv'],'method d',3226)
    groups = table(paths['逐期五组.csv'],'method d bucket',16130)
    screens, pairs = {}, {}
    for m in METHODS:
        dates = sorted(d for method,d in clocks if method==m)
        require(len(dates)==(70 if m in LONG else 1508),m)
        for scope in SCOPES:
            name = m+'_'+scope
            screens[name] = {}
            for i,d in enumerate(dates,1):
                row = cost[m,scope,d]
                sample = timing[m,scope,d]
                ic = rank[m,d]
                chunks = [groups[m,d,str(x)] for x in range(1,6)]
                n = int(ic['n'])
                require(n==sum(int(x['expected']) for x in chunks)==int(sample['n'])==int(clocks[m,d]['pool_n'])
                        and int(ic['priced'])==sum(int(x['priced']) for x in chunks)==n-int(sample['gaps'])
                        and int(row['seq'])==i and int(row['total'])==len(dates),'denominators')
                same(float(row['gross']),float(sample['orig_px'])+float(sample['orig_cash']))
                if m in LONG:
                    x = style[m,scope,d,'joint_liquidity']
                    same(float(x['stock'])+float(x['composition']),float(sample['orig_px']))
            for label,ds in windows(dates):
                rows = [cost[m,scope,d] for d in ds]
                daily = [fees(r,50) for r in rows]
                stats = dict(periods=len(ds),gross_pp=mean(float(r['gross']) for r in rows)*100,
                    stress25=interval([fees(r,25) for r in rows]),stress50=interval(daily),
                    open50=interval([fees(r,50,'open') for r in rows]),
                    positive_low=sum(lo>0 for lo,_ in daily),
                    positive_high=sum(hi>0 for _,hi in daily),
                    omit_best_upper=mean(sorted(hi for _,hi in daily)[:-1]),
                    complete_price=sum(int(timing[m,scope,d]['gaps'])==0 for d in ds),
                    price_gap_count=sum(int(timing[m,scope,d]['gaps_top']) for d in ds),
                    cash_gap_count=sum(int(timing[m,scope,d]['missing_cash_top']) for d in ds))
                if scope=='top20':
                    stats['full_pool_rank_ic']=mean(float(rank[m,d]['ic']) for d in ds)
                    stats['five_group_known_pp']=[100*mean(float(groups[m,d,str(b)]['contribution']) for d in ds) for b in range(1,6)]
                if label in ('all','first','second'):
                    check = prior[m,scope,dict(all='全段',first='前半',second='后半')[label]]
                    for kind,fee in [('stress',25),('stress',50),('open',50)]:
                        for end,value in zip(['low','high'],stats[kind+str(fee)]):
                            same(value,100*float(check[f'{kind}_{end}_{fee}']))
                screens[name][label] = stats
            if m not in ('cm','cg'):
                continue
            periods = {}
            for d in dates:
                r = swaps(long[d],m,20 if scope=='top20' else (len(long[d])+4)//5)
                eq, single = cost['eq',scope,d],cost[m,scope,d]
                same(r['gross_pp'],100*(float(eq['gross'])-float(single['gross'])))
                same(r['price_pp'],100*(float(timing['eq',scope,d]['orig_px'])-float(timing[m,scope,d]['orig_px'])))
                for mode,fee in [('stress',25),('stress',50),('open',50)]:
                    r[mode+str(fee)] = fees(eq,fee,mode,single)
                periods[d]=r
            aggregate={}
            for label,ds in windows(dates):
                rows = [periods[d] for d in ds]
                stats={field:sum(r[field] for r in rows) for field in ('k','changed','missing_in','missing_out','cash_gaps')}
                for field in ('industry','assets','volume','joint'):
                    a,b,c=zip(*(r[field] for r in rows))
                    stats[field]=dict(matched=sum(a),complete=sum(b),known_pp=mean(c))
                for field in ('stress25','stress50','open50'):
                    stats[field]=interval([r[field] for r in rows])
                for field in ('gross_pp','price_pp'):
                    stats[field]=mean(r[field] for r in rows)
                stats['periods']=len(ds)
                stats['positive_low']=sum(r['stress50'][0]>0 for r in rows)
                aggregate[label]=stats
            pairs[name]=dict(months=periods,summary=aggregate)
    return dict(screens=screens,pairs=pairs)


def main():
    volume.require_external_output(OUT)
    require(Path(tempfile.gettempdir()).is_relative_to(volume.ROOT), '请从外盘检查入口运行')
    paths=inputs()
    result=study(paths)
    result.update(grade='C',formal=False,scope='V4.0 Nasdaq普通股，2015–2020冻结名单。按原时钟纽约开盘到开盘，长线月、短线日，仅比较已知贡献。',
        rules=['cm 动量，cg 毛利/总资产，eq 两者等权，up_r 追涨，down_r 反转。top20 原定，fifth 事后探索。前后按期数平分。',
               'screens 与同期全池等权比。pairs 为组合减指定单项，公共基准费用抵消。单位为每期百分点。排名相关和五组均指全池，非前20只。',
               '只按原权重汇总有记录的价格与可估分红，未知未补。stress 仅在推算换手费用时假设未核头寸期末总值不超期初两倍，open 无上限。25/50 为单边基点。区间不覆盖未知收益。',
               'joint 用当期年报SIC前两位、总资产档、20日成交额组。每组按两侧较少名额计算可配数，仅双方价格全有的组贡献计入同类比较，始终除原入选数。不能外推未配部分。',
               '逐月分组字段依次为可配数、价格齐全可配数和已知价格贡献差。行业及总资产为代理。缺口、历史资格、真实成交、总回报、独立有效性与用途均未获确认。'],
        code_sha256=sha(Path(__file__)),pins=PINS,counts=dict(method_periods=3226,scopes=6452,long_keys=27698,paired_months=280))
    raw=(json.dumps(result,ensure_ascii=False,sort_keys=True,allow_nan=False,indent=1)+'\n').encode()
    digest=hashlib.sha256(raw).hexdigest()
    path=OUT/('七步选股增量-'+digest[:12]+'.json')
    with tempfile.NamedTemporaryFile(dir=OUT,delete=False) as tmp:
        tmp.write(raw)
    stage=Path(tmp.name)
    try:
        if not path.exists():
            os.link(stage,path)
        require(sha(path)==digest,'readback')
    finally:
        stage.unlink()
    print(path,digest)


if __name__=='__main__':
    main()

