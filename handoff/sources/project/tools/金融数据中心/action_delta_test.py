"""Replay D007 changes from two ZIPs and test split timing without correcting distributions."""
from collections import Counter,defaultdict
import csv
from fractions import Fraction
import io
from math import prod
from pathlib import Path
import zipfile

from center import M,O,V,read,check,sha,guard,external_output_lock
from governance import WORK,SNAP,RULE,PLAN
from evidence import acquisition,save_new
from normalize import connect
from version_delta import OLD,OUT as DELTA

SCRIPT=Path(__file__)
OUT=WORK/'公司行动版本影响'/sha(SCRIPT)[:16]
RULES={
'目标':'区分跨快照分红和拆股记录变化，核对复权基准和时点对历史值的可能影响。',
'范围':'20261212 归档 D007 至冻结快照的全键。全部新增与移出拆股、修改分红均保留。其他事件仅对账。',
'业务边界':'同一证券代码只作事件检索，不裁定证券连续性。拆股变动可解释分红变化不代表来源正确。',
'输入':'冻结 ZIP、旧 ZIP、版本逐键回读、D003 和 D004 已有同日及前一交易日基准核对。',
'输出':'完整物理差异、每项分红同日和次日口径的适配结果、新增拆股价格观察及缺证清单。',
'判断规则':'两个模型均用新版新增拆股比例连乘再除以移出比例连乘。分别纳入严格晚于和不早于分红日的事件。',
'核验依据':'两个版本的原值、完整主键、已绑定的逐事件复权观察。公司公告原件仍需独立核实。',
'容差':'用有理数精确算区间。仅在两值均可记为五位小数时试验各半个 0.00001 的取整区间。额外保留严格相等结果。',
'异常分类':'因子未改变、仅同日可解释、两种都能解释、两种都无法解释及更高精度另列。保留反例。',
'修复方法':'回查原件、除权日、分配类型、股份类别、ADR 比率、拆分修订链及原始价格。',
'修复边界':'不以比率选择原值、不为适配调整日期、不自动改分红、价格或历史回报。',
'关联影响':'Q06、Q08、Q09、Q20、Q21。未启用历史计算或自动合并。',
'独立验收':'Python 原始 ZIP 对比与分区 SQL 变更键逐条一致，原始倍数及比分区留痕。检查常数、同日和反例。',
'失败恢复':'任一输入、规则或快照漂移中止。原文件只读，按程序版本独立保存并回读。',
'完成条件':'所有差分可对应旧新原件，全部试验有结论和未决项。模拟适配不计作数据通过。',
'持续维护':'保持来源、规则、价格核验和版本差异绑定，新增证据按影响范围重验。'}

def original(path,spec,digest):
    check(path.stat().st_dev==O.stat().st_dev and sha(path)==digest,'actions ZIP')
    result={}
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as f:
        reader=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        cols=next(reader)
        check(cols==spec['fields'] and len(cols)==len(spec['pk'])+1,'actions schema')
        indexes=[cols.index(k) for k in spec['pk']]
        position=cols.index('value')
        for row in reader:
            key=tuple(row[i] for i in indexes)
            check(len(cols)==len(row) and key not in result,'actions key')
            result[key]=row[position]
    return result

def test(x,y,factor):
    check(factor>0,'invalid ratio')
    residual=abs(x-factor*y)
    if factor==1:
        return 'NO_STEP'
    if residual==0:
        return 'EXACT'
    if (x*100000).denominator!=1 or (y*100000).denominator!=1:
        return 'HIGHER_PRECISION'
    return 'INTERVAL' if residual*200000<=1+factor else 'OUTSIDE'

def run():
    guard(OUT)
    check(test(Fraction('.23'),Fraction('.21905'),Fraction('1.05'))=='INTERVAL' and
          test(Fraction(1),Fraction(1),Fraction(1))=='NO_STEP' and
          test(Fraction(1),Fraction(1),Fraction(2))=='OUTSIDE' and
          test(Fraction(1),Fraction('.5'),Fraction(2))=='EXACT','counterexamples')
    spec=read(SNAP)['actions']
    proof=acquisition()['tables']
    cfg=read(DELTA/'规则与范围.json')
    check(cfg['index']==sha(OLD) and cfg['archives']==proof and cfg['plan']==sha(PLAN),'delta policy')
    old,=[p for p in read(OLD) if p.endswith('/20261212/actions.zip')]
    before=read(OLD)[old]['sha256']
    after=proof['actions']['sha256']
    prev=original(Path(old),spec,before)
    current=original(Path(spec['path']),spec,after)
    changes={k:'OLD_ONLY' for k in prev.keys()-current.keys()}
    changes.update({k:'NEW_ONLY' for k in current.keys()-prev.keys()})
    changes.update({k:'CHANGED' for k,x in prev.items() if k in current and x!=current[k]})
    ref=DELTA/'actions'/before
    cert=ref/'版本差异.json'
    check(sha(cert)==read(DELTA/'actions/历史对账.json')['pairs'][old],'delta receipt')
    files=[]
    for year,digest in read(cert)['parts'].items():
        receipt=ref/year/'回读.json'
        delta=ref/year/'键.parquet'
        check(sha(receipt)==digest and sha(delta)==read(receipt)['digest'],'delta partition')
        files.append(str(delta))
    with connect() as db:
        db.read_parquet(files,hive_partitioning=False).create_view('delta')
        rows=db.sql('select * exclude(field_mask) from delta').fetchall()
        check(len(rows)==len(changes) and {r[:-1]:r[-1] for r in rows}==changes,'independent action keys')
    baseline=WORK/'行情参照'/('拆股口径-'+sha(SCRIPT.with_name('split_basis_check.py'))[:16])
    split=baseline/'拆股基准核对.json'
    report=read(split)
    check(report['plan']==sha(PLAN) and report['binding']==sha(baseline/'规则与范围.json'),'split policy')
    quotes={}
    for t in ['stocks','funds']:
        path=baseline/(t+'.json')
        check(sha(path)==report['tables'][t]['sha256'],'split digest')
        quotes[t]={(x['ticker'],x['date'],Fraction(x['factor'])):[x['primary_state'],x['reference_state']]
                   for x in read(path)['rows']}
    steps=defaultdict(list)
    dividends=[]
    splits=[]
    summary=Counter()
    for key,state in sorted(changes.items()):
        day,kind,ticker=key[:3]
        if kind=='split':
            ratio=Fraction(current.get(key,'1'))/Fraction(prev.get(key,'1'))
            steps[ticker].append((day,ratio))
            evidence={t:match[(ticker,day,Fraction(current[key]))] for t,match in quotes.items()
                      if key in current and (ticker,day,Fraction(current[key])) in match}
            splits.append(dict(key=list(key),state=state,step=str(ratio),quotes=evidence))
            check(key not in current or evidence,'missing prior observation')
    for key,state in sorted(changes.items()):
        day,kind,ticker=key[:3]
        if kind!='dividend' or state!='CHANGED':
            continue
        x,y=Fraction(prev[key]),Fraction(current[key])
        later=prod((v for d,v in steps[ticker] if d>day),start=Fraction(1))
        inclusive=later*prod((v for d,v in steps[ticker] if d==day),start=Fraction(1))
        pair=[test(x,y,later),test(x,y,inclusive)]
        summary['/'.join(pair)]+=1
        dividends.append(dict(key=list(key),after=str(later),inclusive=str(inclusive),outcomes=pair))
    check(sum(summary.values())==sum(k[1]=='dividend' and v=='CHANGED' for k,v in changes.items()),'all dividends')
    OUT.mkdir(parents=True,exist_ok=True)
    delta=[dict(key=list(k),state=v,old=prev.get(k),new=current.get(k)) for k,v in sorted(changes.items())]
    path=OUT/'分红与拆股变更.json'
    digest=save_new(path,dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),rules=RULES,
        archive=[before,after],reference=sha(cert),split_policy=sha(split),keys=spec['pk'],changes=delta,
        dividends=dividends,splits=splits,results=dict(summary),corrected=0,published=False))
    print(digest,len(delta),len(splits),len(dividends),dict(summary))

if __name__=='__main__':
    with external_output_lock(M/'公司行动版本影响.lock'):
        run()
