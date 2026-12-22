"""Development-only comparison of fixed-fee missing-weight sensitivity. No new positions."""
import csv
import hashlib
import json
from collections import Counter, defaultdict
from decimal import Decimal as D
from pathlib import Path
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parent))
from selection_increment_v40 import volume, BASE, OUT, sha, require, same

PINS = {
    '盈利组事件分解-e80787b5d642':'3488cf66252c7759cc74d366c470b6ece922917fefda279104f063d6cdc2dbf5',
    '盈利组换股与入场-7a6cd0fd4d5f':'c040f1c9a3eeed09119f3393d621d21757f9bcd8ceca8a72039f33869a36264d',
    '五榜延迟诊断-656144eb32cf':'2b37e3e387d77a6364a6cc665ff8863654acddd9e9c740f32d9097eba2a879d4',
}


def load(folder, file):
    path=BASE/folder
    rec=path/'复验.json'
    require(rec.resolve()==rec and sha(rec)==PINS[folder],folder)
    info=json.loads(rec.read_bytes())
    require(info['grade']=='C' and info['formal'] is False and sha(path/file)==info['files'][file],file)
    with (path/file).open() as f:
        return list(csv.DictReader(f))


def audit():
    old,new,cost=PINS
    rows=load(old,'逐股情景.csv')
    more=load(new,'剩余132项.csv')
    a,b=({(r['d'],r['sid']):r for r in data} for data in [rows,more])
    require(len(rows)==len(a)==350 and len(more)==len(b)==132,'duplicates')
    require({key for key,r in a.items() if not r['trial']}==set(b),'overlap')
    baseline,=[r for r in load(cost,'同日三时点.csv') if (r['method'],r['scope'],r['bps'])==('cg','fifth','50')]
    changes=defaultdict(D)
    unpriced=Counter()
    missing_weight=defaultdict(D)
    check=D(0)
    for key,r in a.items():
        require('2015'<=key[0][:4]<=r['end2'][:4]<='2020','date')
        chosen=r['picked']=='true'
        w=D(int(chosen))/D(r['k'])-1/D(r['n'])
        same(w,D(r['wt']))
        if key in b:
            t=b[key]
            require(all(r[s]==t[s] for s in ('n','k','ticker','picked','start2','end2')),key)
            if not t['right_price']:
                unpriced[chosen]+=1
                missing_weight[chosen]+=abs(w)/70
                continue
            value=(D(t['cash'])+D(t['ratio'] or 0)*D(t['successor_open_unadjusted'] or 0))/D(t['entry_op'])-1
            same(value,D(t['right_price']))
            effect=D(t['delta_pp'])
        else:
            value=D(r['trial'])
            effect=D(r['effect_pp'])
        same(effect,w*value*100/70)
        changes[key[0]]+=w*value
        check+=effect
    require(unpriced==Counter({True:21,False:104}),'missing counts')
    net=sum(changes.values())*100/70
    same(check,net)
    adjusted=[D(baseline['delay_'+s])+net for s in ('lo','hi')]
    return dict(grade='C',formal=False,pins=PINS,code=sha(Path(__file__)),
        scope='2015–2020 毛利资产比前20%探索，晚一日开盘，70个月，买卖各50基点。仅按未核头寸两倍估费情景固定费用。未核收益不作填充，不假设已成交。',
        original_missing=350,scenarios=[218,7],unpriced_selected=21,unpriced_other=104,
        adjustment_pp=net,conditional_pp=adjusted,
        unknown_weight_pct=[100*missing_weight[flag] for flag in (True,False)],
        symmetric_adverse_threshold_pct=[x/sum(missing_weight.values()) for x in adjusted],
        explanation='两批按月份与永久编号核对，不重叠。另列压力临界值，若余下入选记录均亏损同一百分比、未入选记录均上涨相同比例，恰好抵消已知差所需幅度。仅为算术敏感性，不能证明可成交、实际收益或预测能力。')


if __name__=='__main__':
    volume.require_external_output(OUT)
    require(Path(tempfile.gettempdir()).is_relative_to(volume.ROOT),'T7')
    obj=audit()
    raw=json.dumps(obj,ensure_ascii=False,default=str,indent=1).encode()
    h=hashlib.sha256(raw).hexdigest()
    path=OUT/('盈利组缺口交叉核对-'+h[:12]+'.json')
    if not path.exists():
        with path.open('xb') as f:
            f.write(raw)
    require(sha(path)==h,'readback')
    print(h, obj['adjustment_pp'],obj['conditional_pp'],obj['symmetric_adverse_threshold_pct'])

