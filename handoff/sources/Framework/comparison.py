"""Frozen grade-C aggregate comparison only. No individual observations or return recomputation."""
from decimal import Decimal
import re
import receipt as r
BASE='金融数据中心/00_执行管理/V4.0五榜收益/4e52778143f50212/'
FOLDER=BASE+'报告-7441ed6f8311/'
PIN='0ba2713505c0044b79dba5ffea9fb94968dbd1ca1045a307b1c8a2b70a534455'
def ensure(test):
    if not test:raise ValueError('frozen result mismatch')
def get(path,sha):
    raw=r.raw_file(r.ROOT.parent,path,16<<20)
    ensure(r.sha(raw)==sha)
    return raw
def reconcile(rows,html):
    table=[re.findall('<td[^>]*>(.*?)</td>',x) for x in re.findall('<tr>(.*?)</tr>',html)][1:6]
    ensure([x['method'] for x in rows]==['cm','cg','eq','up_r','down_r'])
    result=[]
    for i,(x,cells) in enumerate(zip(rows,table,strict=True)):
        line='月' if i<3 else '日'
        def pct(k):return format(Decimal(str(x[k]))*100,'+.3f')
        n=x['periods']
        ensure(n==(70 if i<3 else 1508) and x['seats']==20*n and
               0<=x['wins']<=x['pairs']<=x['full_top']<=n and 20*x['full_top']<=x['known']<=x['seats'])
        name=x['name']+' · '+line
        ensure(cells==[name,pct('full_top_mean')+'%',f"{x['full_top']}/{n}",f"{x['known']:,}/{x['seats']:,}",
                       pct('known_diff'),pct('median_diff'),f"{x['wins']}/{x['pairs']}"])
        result.append(dict(name=name,mean=cells[4],median=cells[5],top=cells[2],coverage=cells[3],pairs=cells[6]))
    return result
def read():
    try:
        doc=r.parse(get(FOLDER+'报告.json',PIN))
        pins={k.removeprefix('/Volumes/量化研究数据/计算结果/'):v for k,v in doc['pins'].items()}
        refs={k:r.parse(get(k,v)) for k,v in pins.items()}
        run=refs[BASE+'运行回执.json']
        audit=refs[BASE+'独立复算-389ae5abf048/复验.json']
        ensure(audit['source']==pins[BASE+'运行回执.json'] and run['years']==[2015,2020] and run['grade']=='C'
               and run['formal'] is audit['formal'] is run['total_return_verified'] is False)
        html=get(FOLDER+'五榜历史表现.html',doc['files']['五榜历史表现.html']).decode()
        return dict(state='diagnostic',report=PIN,independent=pins[BASE+'独立复算-389ae5abf048/复验.json'],
                    grade='C',rows=reconcile(audit['methods'],html),current=False,validated=False)
    except (OSError,ValueError,KeyError,IndexError,TypeError,ArithmeticError):
        return dict(state='unavailable',rows=[],current=False,validated=False)
