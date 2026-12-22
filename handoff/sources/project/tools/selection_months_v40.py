"""Diagnose reliance on individual months without changing selections or turnover."""
import csv
import hashlib
import json
from pathlib import Path
import sys
from statistics import fmean
from tempfile import gettempdir

sys.path.insert(0,str(Path(__file__).resolve().parent))
from selection_increment_v40 import BASE,OUT,volume,sha,same,require

PIN='bd919be267dd9b274533db5ce8f6714d139421810fdc641e7227e0afb8845419'


def compare():
    root=BASE/'五榜费用复核-3155102fe319'
    receipt=root/'复验.json'
    require(sha(receipt)==PIN,'fee pin')
    doc=json.loads(receipt.read_bytes())
    require(doc['grade']=='C' and doc['formal'] is False,'scope')
    p=BASE/'历史卖出费与承受空间-3435e2acb8cb/逐期卖出拆分.csv'
    q=root/'同窗费用复算.csv'
    require(sha(p)==doc['pins'][str(p)] and sha(q)==doc['files'][q.name],'input')
    with p.open() as f:
        rows=[r for r in csv.DictReader(f) if r['method'] in ('cg','eq','cm')]
    with q.open() as f:
        ref=[r for r in csv.DictReader(f) if r['method'] in ('cg','eq','cm')]
    out=[]
    for a in ref:
        if a['segment']!='all':
            continue
        series=sorted([r for r in rows if all(a[k]==r[k] for k in ('method','scope','shift','cap'))],key=lambda r:r['d'])
        require(len(series)==len({r['d'] for r in series})==70 and all(
            '2015'<=r['d']<r['en']<r['ex']<'2021' and int(r['seq'])==i and r['total']=='70'
            for i,r in enumerate(series,1)), 'dates')
        result={k:a[k] for k in ('method','scope','shift','cap','baseline')}
        for side,other in [('lo','hi'),('hi','lo')]:
            def expense(r,leg,b):
                return float(r[f'{leg}_fee_{b}'])+.25*float(r[f'{leg}_turn_{b}'])
            v=[float(r['gross_pp'])-expense(r,'top',other)+(expense(r,'pool',side) if a['baseline']=='both' else 0.) for r in series]
            same(fmean(v),float(a['other25_pp_'+side]))
            for label,part in [('first',v[:35]),('last',v[35:])]:
                b,=[x for x in ref if all(x[k]==result[k] for k in ('method','scope','shift','cap','baseline')) and x['segment']==label]
                same(fmean(part),float(b['other25_pp_'+side]))
            leave=[fmean(v[:j]+v[j+1:]) for j in range(70)]
            ordered=sorted(v)
            same(min(leave),fmean(ordered[:-1]))
            same(max(leave),fmean(ordered[1:]))
            result[side]=dict(average=fmean(v),wins=sum(x>0 for x in v),omit_one=[min(leave),max(leave)],
                best=series[v.index(max(v))]['d'],without_best_three=fmean(ordered[:-3]),
                halves_without_best=[fmean(sorted(part)[:-1]) for part in (v[:35],v[35:])])
        out.append(result)
    require(len(out)==48,'all cases')
    return out


if __name__=='__main__':
    volume.require_external_output(OUT)
    require(Path(gettempdir()).is_relative_to(volume.ROOT),'external only')
    res=compare()
    doc=dict(grade='C',formal=False,scope='2015–2020，长线70月，按原分母计算的已知贡献差，每月百分点。买卖各25基点另估历史卖出费。仅在统计时排除月份，保留原交易与换手，未改规则。分别对费用区间两端排序。事后敏感度，不代表实际收益。',pin=PIN,code=sha(Path(__file__)),results=res)
    raw=json.dumps(doc,ensure_ascii=False,allow_nan=False,indent=1).encode()
    h=hashlib.sha256(raw).hexdigest()
    path=OUT/('长线月份集中度-'+h[:12]+'.json')
    if not path.exists():
        with path.open('xb') as f:
            f.write(raw)
    require(sha(path)==h,'readback')
    print(h)
    for row in res:
        if row['cap']=='stress' and row['method']=='cg':
            print(row['scope'],row['shift'],row['baseline'],*[tuple(round(n,4) for n in [a['average'],a['wins'],*a['omit_one'],a['without_best_three']]) for a in (row['lo'],row['hi'])])
