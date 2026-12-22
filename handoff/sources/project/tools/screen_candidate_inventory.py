"""Metadata only. Never load returns or run a factor."""
import csv
import hashlib
import json
from pathlib import Path
import sys
from tempfile import gettempdir
from collections import defaultdict

project=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(project/'05_数据与运行支撑/Investment_OS_2.0'))
from domains.portal import catalogue

pool = {
    'JKP153:ocf_at': ['盈利质量','经营现金流占总资产','高','原始现金流量表和总资产，核对可见日期、年报口径与回补'],
    'JKP153:sale_gr1': ['成长','营收同比增长','高','连续可比两期营收，核对报告期、币种及分母'],
    'JKP153:cash_at': ['财务健康','现金及现金等价物占总资产','高','现金及现金等价物、总资产，注意金融行业差异'],
    'JKP153:prc_highprc_252d': ['价格行为','价格接近过去十二个月高点的程度','高','核对整月窗口、调整口径、停牌和拆并股'],
    'TALIB::IBS': ['价格行为','当日收盘在日内区间的位置','低','同单位高低收盘价、无波幅按原定义，保留延迟时钟'],
    'TALIB::CMF': ['市场行为','二十日收盘位置与成交量','高','二十日高低收盘价和成交量，核对零量、停牌与股份口径']
}
base={'JKP153:gp_at','JKP153:ret_12_1','TALIB::ROC','TALIB::NATR'}


def read(path):
    with path.open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))


def check(ok,msg):
    if not ok:
        raise ValueError(msg)


def prepare():
    root=catalogue.guard.ROOT
    out=root/'05_数据与运行支撑/研究工作台'
    catalogue.guard.require_external_output(out)
    check(Path(gettempdir()).is_relative_to(root),'external only')
    path=root/catalogue._INDEX
    idx=read(path)
    spec=catalogue.summary()
    check(spec['status']=='ok' and spec['source_sha256']==hashlib.sha256(path.read_bytes()).hexdigest(),'index')
    main=read(path.parent/'批次任务表.csv')
    mvp=read(path.parent/'MVP首批任务表.csv')
    check(len(main)==len(set(x['batch_id'] for x in main))==1716 and len(mvp)==len(set(x['batch_id'] for x in mvp))==528,'plan')
    check({x['component_lookup'].split(' = ')[-1] for x in mvp}==base,'prior')
    groups=defaultdict(list)
    for r,x in zip(idx,spec['rows'],strict=True):
        key=r['source_id']
        check((key,r['component'],r['formula_version'])==(x['factor_id'],x['component_id'],x['version']),key)
        groups[key].append((r,x))
    check(len(groups)==527 and len(idx)==578 and len({i['definition_sha256'] for i in idx})==24,'scope')
    check(set(pool)<=groups.keys() and not base.intersection(pool),'candidate')
    audit={}
    selected={}
    for key,items in groups.items():
        audit[key]={'components':[r['component'] for r,x in items],
                    'disposition':'候选' if key in pool else '原有基准或风险项' if key in base else '本轮未选，未判定无效'}
        if key not in pool:
            continue
        check(len(items)==1,key)
        r,x=items[0]
        months=[v['month'] for v in main if v['lane']==r['lane'] and '2015-01'<=v['month']<='2020-12']
        check(len(months)==len(set(months))==72,key)
        selected[key]=dict(hypothesis=pool[key],formula=x['formula'],version=x['version'],definition_sha256=x['definition_sha256'],
            component=r['component'],frequency=r['frequency'],lane=r['lane'],required_roles=r['required_roles'],
            calculator=r['calculator'],entry=r['entry'],code_exists=(project/r['calculator']).is_file(),
            prior=x['legacy_coverage'],planned_months=len(months),actual_coverage=None,permit_verified=False)
    check(len({v['formula'] for v in selected.values()})==6,'identical definitions')
    result=dict(grade='C',formal=False,index_pin=spec['source_sha256'],script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        scope='候选清单，仅核定义和计划。未读取新候选收益、未运行排名、未判定因子有效。',counts=[527,578,24,1716,528],
        candidates=selected,disposition=audit,value='价值类未确认可按当时总市值还原的直接估值定义，单列缺口。不得用价格水平代替。',
        next='先查历史输入覆盖、资格和许可，检查 IBS 与 CMF 等同源指标重合，再单独锁定新试验。未经核对不合成权重。')
    data=json.dumps(result,ensure_ascii=False,sort_keys=True,indent=1).encode()
    digest=hashlib.sha256(data).hexdigest()
    f=out/('首批新因子候选-'+digest[:12]+'.json')
    if not f.exists():
        with f.open('xb') as fp:
            fp.write(data)
    check(hashlib.sha256(f.read_bytes()).hexdigest()==digest,'readback')
    print(digest,{k:v['code_exists'] for k,v in selected.items()})


if __name__=='__main__':
    prepare()

