"""Cross-check unchanged V4.0 choices against all published timing and fee cases."""
from pathlib import Path
import csv
import hashlib
import json
import math
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parent))
from selection_increment_v40 import BASE, OUT, METHODS, SCOPES, volume, table, require, sha, same

PINS={
    '七步选股增量-e0d11828b74f.json':'e0d11828b74fdfa0962370168f90dcffbfad9cb25ad5bfb2fbfc615bfb0cb458',
    '七步组合交叉复核-980fb768cd5f.json':'980fb768cd5f17a5b7489fc9e5ced195d26635f0c38b8f8f0a453c9cd49c35b3',
    '独立验证与展示演练-0e67c3c7901e.json':'0e67c3c7901ed9131e32bed86d7cfbd8736cfe08dea661a5383c96e05619ab18',
    '五榜延迟诊断-656144eb32cf':'2b37e3e387d77a6364a6cc665ff8863654acddd9e9c740f32d9097eba2a879d4',
    '盈利组缺口归因-fc71257439ae':'b7468ead3d10f9718bd4933d1caa83d5d969446c4a2ae866b72697fc34b9de35'
}
TIMES=('orig','close','delay')
BPS=(0,5,10,25,50)


def load():
    docs=[]
    for name,pin in PINS.items():
        p=OUT/name if name.endswith('.json') else BASE/name/'复验.json'
        require(p.resolve()==p and sha(p)==pin,p)
        info=json.loads(p.read_bytes())
        require(info['grade']=='C' and info['formal'] is False,p)
        for f,h in info.get('files',{}).items():
            require(Path(f).name==f and sha(p.parent/f)==h, f)
        docs.append(info)
    inc,cross,prep,delay,gaps=docs
    require(cross['verified_sha256']==next(iter(PINS.values())), 'pair audit')
    require(prep['independent_validated'] is False and prep['release'] is False,'independent seal')
    for name,doc in zip(['selection_increment_v40','verify_selection_increment_v40','rehearse_selection_v40'],docs):
        require(sha(Path(__file__).with_name(name+'.py')) in [doc.get('code_sha256'),doc.get('code'),doc.get('source')],name)
    return inc,cross


def review():
    inc,cross=load()
    p=BASE/'五榜延迟诊断-656144eb32cf'/'同日三时点.csv'
    rows=table(p,'method scope bps',50)
    intervals={}
    for scope in SCOPES:
        for method in METHODS:
            full=inc['screens'][method+'_'+scope]['all']
            for b in BPS:
                row=rows[method,scope,str(b)]
                require(int(row['periods'])==(1507 if method.endswith('_r') else 70),'periods')
                for t in TIMES:
                    low,high=[float(row[t+'_'+side]) for side in ['lo','hi']]
                    require(math.isfinite(low) and math.isfinite(high) and low<=high+1e-10,'range')
                    intervals[method,scope,t,b]=(low,high)
                    if b==0:
                        same(low,high)
                    else:
                        for i,x in enumerate((low,high)):
                            initial=intervals[method,scope,t,0][i]
                            end=float(rows[method,scope,'50'][t+('_lo','_hi')[i]])
                            same(x,initial+(end-initial)*b/50)
                    if t=='orig' and not method.endswith('_r') and b in (25,50):
                        for actual,expected in zip((low,high),full['stress'+str(b)]):
                            same(actual,expected)
    stress={}
    for scope in SCOPES:
        for m in METHODS:
            grid={str(b):[intervals[m,scope,t,b] for t in TIMES] for b in BPS}
            stress[m+'_'+scope]=dict(pp=grid,
                all_positive_bps=[b for b in BPS if all(x[0]>0 for x in grid[str(b)])],
                all_negative_bps=[b for b in BPS if all(x[1]<0 for x in grid[str(b)])])
        for m in ('cg','cm'):
            key=m+'_'+scope
            bounds={}
            for b in BPS:
                bounds[str(b)]=[]
                for t in TIMES:
                    a=intervals['eq',scope,t,b]
                    c=intervals[m,scope,t,b]
                    bounds[str(b)].append((a[0]-c[1],a[1]-c[0]))
            diff=inc['pairs'][key]['summary']['all']
            same(diff['gross_pp'],bounds['0'][0][0])
            same(diff['price_pp'],cross['summary'][key]['known_price_pp'])
            require(bounds['50'][0][0]<=diff['stress50'][0]+1e-10 and
                    bounds['50'][0][1]>=diff['stress50'][1]-1e-10,'pool cancellation')
            stress['eq_minus_'+key]=dict(conservative_pp=bounds,exact_original=diff,
                all_negative_bps=[b for b in BPS if all(x[1]<0 for x in bounds[str(b)])],
                all_positive_bps=[b for b in BPS if all(x[0]>0 for x in bounds[str(b)])])
    cashfile=BASE/'盈利组缺口归因-fc71257439ae'/'现金收购试算.csv'
    with cashfile.open() as f:
        cash=list(csv.DictReader(f))
    priced=[r for r in cash if r['priced']=='true']
    require(len(cash)==len({(r['d'],r['sid']) for r in cash})==110 and len(priced)==97,'cash')
    for r in priced:
        require('2015'<=r['d'][:4]<=r['end2'][:4]<='2020','dates')
        weight=(1/int(r['k']) if r['picked']=='true' else 0)-1/int(r['n'])
        same(float(r['wt']),weight)
        same(float(r['impact_pp']),weight*float(r['r'])*100/70)
    change=math.fsum(float(r['impact_pp']) for r in priced)
    return dict(grade='C',formal=False,scope='2015–2020 开发段。长线70月，短线同窗1507日，末期不跨段。仅为已知相对贡献，未补未知权重。',pins=PINS,
        code=sha(Path(__file__)),timing=TIMES,fees=BPS,results=stress,
        definitions=['top20 原前20只，fifth 事后前20%。cg 盈利能力，cm 动量，eq 两项等权，up_r 追涨，down_r 反转。',
        '三种时点为开盘、同日收盘、下一交易日开盘。单边总摩擦单位基点。单位为每期平均百分点，含可估分红。费用压力估算限未核头寸期末市值为期初两倍以内。实际成交与未知收益另验。',
        '组合减单项取两侧区间端点之差作为保守外界。原时点另列抵消同池基准后的更紧区间。97笔现金收购情景仅用在盈利能力前20%延后一天，不改变其他方法。'],
        delayed_cash_case=dict(seats=97,unresolved=13,change_pp=change,
             fixed_fee_pp=[x+change for x in intervals['cg','fifth','delay',50]]),
        status='未完成独立验证，不发布。前20只规则保留原判定，前20%仅作下一步研究。')


if __name__=='__main__':
    volume.require_external_output(OUT)
    require(Path(tempfile.gettempdir()).is_relative_to(volume.ROOT),'T7 required')
    result=review()
    raw=json.dumps(result,sort_keys=True,ensure_ascii=False,indent=1,allow_nan=False).encode()
    h=hashlib.sha256(raw).hexdigest()
    path=OUT/('五榜时点与组合复核-'+h[:12]+'.json')
    if not path.exists():
        with path.open('xb') as f:
            f.write(raw)
    require(sha(path)==h,'readback')
    print(path,h,result['delayed_cash_case'])
    for k,r in result['results'].items():
        print(k, 'above', r['all_positive_bps'],'below', r['all_negative_bps'])

