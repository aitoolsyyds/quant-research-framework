"""Reconstruct both axes from the three vendor ZIPs, using integers and closed intervals."""
from collections import Counter
from decimal import Decimal
from itertools import groupby
from operator import itemgetter
from pathlib import Path
import csv
import io
import zipfile

from center import M,V,check,external_output_lock,guard,read,sha
from evidence import acquisition,save_new
from governance import WORK,RULE,SNAP,PLAN,FIELDS

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓精度'/sha(SCRIPT)[:16]
TYPES='SHR CLL PUT WNT DBT PRF FND UND'.split()
AXES={'holdings_ticker':('ticker','holders'),'holdings_investor':('investorid','holdings')}
POLICY={
'目标':'逐季度从原始 ZIP 复算明细、分类、总额、占比四层能否同时满足取整必要条件。',
'范围':'三张持仓表全部行、八种证券类别、两个汇总方向。缺零、单个头寸与低占比分开。',
'业务边界':'持仓价值按字典百万美元、数量按千单位。类别数量不跨品种相加。占比以当季所有机构持仓为候选分母。',
'输入':'冻结原始 D010、D011、D012，来源字段定义及主键。独立于分区及旧复算结果。',
'输出':'季度分母交集、实际计数、金额及数量差异、占比差异与越过取整界限的行。',
'判断规则':'按类别对明细和汇总构造取整区间交集。再与每个键的总额相交，按两个方向的和构造季度分母交集。以交叉相乘查占比必要条件。',
'核验依据':'冻结 descriptions、原始 CSV、逐键分区独立实现及边界反例。SEC 原表和修订另验。',
'容差':'计数零误差。金额和数量最后一位为 0.1，按非负数和最近取整闭区间诊断。占比用 0.001 个百分点。边界包含两侧，不假设实际取舍规则。',
'异常分类':'结构差异和超界单列。区间可相交不证明事实或联合可行性，留待原件核实。',
'修复方法':'追溯管理人、报告期、证券标识、13F 修订与单位；更正前联查双向汇总及各季度占比。',
'修复边界':'不截断原值、补零缺行、汇总倒推或据显示精度改动记录。',
'关联影响':'Q16、Q19、Q22、机构持仓百分比与后续依赖。此处不生成因子。',
'独立验收':'独立读取 Parquet，复算两个方向所有类别、分母与占比，逐年与原有整数和十进制结果对比。',
'失败恢复':'逐季度原子保存，原件校验后重读。相同哈希只复用原件已确认覆盖的证据。',
'完成条件':'全键覆盖、三表计数闭合及独立复算一致才登记部分证据，未授予正式资格。',
'持续维护':'新快照、类别、舍入或定义变化按相关季度重验，保留旧回执。'}

def number(x,places=1):
    a,dot,b=x.partition('.')
    if not (a.isdecimal() and (not dot or b.isdecimal()) and len(b)<=places):
        raise ValueError('invalid unsigned decimal')
    return int(a+b.ljust(places,'0'))

def raw(t,item):
    with zipfile.ZipFile(item['path']) as z:
        member,=z.namelist()
        with z.open(member) as src:
            reader=csv.reader(io.TextIOWrapper(src,encoding='utf-8-sig',newline=''),strict=True)
            fields=next(reader)
            check(fields==item['fields'],'header '+t)
            for date,rows in groupby(reader,key=itemgetter(fields.index('date'))):
                yield date,rows,fields

def bounds(v,n,reported):
    if n==0:
        check(reported==0,'non-zero summary in empty category')
    return max(0,2*v-n,2*reported-1),min(2*v+n,2*reported+1)

def scan_axis(t,detail,rows,fields):
    key,suffix=AXES[t]
    count=Counter()
    vals={}
    exceptions=[]
    for row in rows:
        record=dict(zip(fields,row,strict=True))
        code=record[key]
        check(code not in vals and code in detail,'unexpected/duplicate summary')
        total=number(record['totalvalue'])
        pct=number(record['percentoftotal'],3)
        n=low=high=amount=0
        for kind in TYPES:
            k=kind.lower()
            m,vs,us=detail[code].get(kind,(0,0,0))
            nr=int(record[k+suffix])
            v=number(record[k+'value'])
            u=number(record[k+'units'])
            check(nr==m,'position count mismatch')
            n+=m
            amount+=vs
            count['value_diff']+=int(vs!=v)
            count['unit_diff']+=int(us!=u)
            minimum,maximum=bounds(vs,m,v)
            umin,umax=bounds(us,m,u)
            if minimum>maximum or umin>umax:
                exceptions.append([code,k,minimum,maximum,umin,umax])
            low+=minimum
            high+=maximum
        low=max(low,2*total-1)
        high=min(high,2*total+1)
        if low>high:
            exceptions.append([code,'total',low,high])
        count['positions']+=n
        count['summary']+=1
        count['total_diff']+=int(amount!=total)
        count['total_tenths']+=total
        count['sum_milli_pct']+=pct
        count['lo']+=low
        count['hi']+=high
        vals[code]=(total,pct,low,high)
    check(len(vals)==len(detail),'missing summary')
    return dict(counts=dict(count),exceptions=exceptions),vals

def percentages(result,values,lo,hi,valid):
    counts=result['counts']
    total=counts['total_tenths']
    check(total>0,'denominator')
    counts.update(zero_pct=0,outside=0,rounded_diff=0,unresolved=0)
    for key,(value,pct,minimum,maximum) in values.items():
        counts['zero_pct']+=int(pct==0)
        counts['rounded_diff']+=int((200000*value+total)//(2*total)!=pct)
        if not valid:
            counts['unresolved']+=1
        elif 200000*minimum>(2*pct+1)*hi or 200000*maximum<(2*pct-1)*lo:
            counts['outside']+=1
            result['exceptions'].append([key,'percent',pct,minimum,maximum])

def replay():
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    proof=acquisition()['tables']
    inputs={k:read(SNAP)[k] for k in ('holdings',*AXES)}
    check(sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name] and len(POLICY)==16,'frozen policy')
    check(inputs['holdings']['fields']=='ticker investorid securitytype date value units'.split(),'detail columns')
    hashes={t:sha(Path(s['path'])) for t,s in inputs.items()}
    check(hashes=={t:proof[t]['sha256'] for t in inputs},'original ZIP digest')
    cfg=dict(rule=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,
             files=hashes,fields=sha(FIELDS),rows={t:proof[t]['rows'] for t in inputs})
    policy=save_new(OUT/'范围.json',cfg)
    manifest=OUT/'原包回读.json'
    if manifest.exists():
        r=read(manifest)
        check(r['policy']==policy and all(sha(OUT/(d+'.json'))==h for d,h in r['dates'].items()),'cache drift')
        print('verified raw holdings',r['counts'],len(r['dates']))
        return
    check(bounds(10,1,11)==(21,21) and bounds(10,1,12)==(23,21)
          and bounds(0,0,0)==(0,0) and number('0.001',3)==1,'boundaries')
    summaries={t:raw(t,inputs[t]) for t in AXES}
    batches={}
    counts=Counter()
    for date,lines,_ in raw('holdings',inputs['holdings']):
        check(date not in batches,'non-contiguous report date')
        by_symbol={}
        by_manager={}
        n=0
        for ticker,investor,kind,day,value,units in lines:
            if kind not in TYPES or not ticker or not investor:
                raise ValueError('unrecognized holding dimension')
            money=number(value)
            shares=number(units)
            for group,code in ((by_symbol,ticker),(by_manager,investor)):
                cell=group.setdefault(code,{}).setdefault(kind,[0,0,0])
                cell[0]+=1
                cell[1]+=money
                cell[2]+=shares
            n+=1
        pairs={}
        values={}
        for t,data in [('holdings_ticker',by_symbol),('holdings_investor',by_manager)]:
            day,summary,head=next(summaries[t])
            check(day==date,'quarters differ '+t+' '+day+' '+date)
            pairs[t],values[t]=scan_axis(t,data,summary,head)
            check(pairs[t]['counts']['positions']==n,'position totals')
            counts[t]+=pairs[t]['counts']['summary']
        lo=max(x['counts']['lo'] for x in pairs.values())
        hi=min(x['counts']['hi'] for x in pairs.values())
        valid=0<lo<=hi and all(not x['exceptions'] for x in pairs.values())
        for t in pairs:
            percentages(pairs[t],values[t],lo,hi,valid)
        batches[date]=save_new(OUT/(date+'.json'),dict(policy=policy,day=date,rows=n,axes=pairs,
                    lower20=lo,upper20=hi,usable_as_diagnostic=valid))
        counts['holdings']+=n
        print(date,n,valid,[x['counts']['outside'] for x in pairs.values()],flush=True)
    check(all(next(it,None) is None for it in summaries.values()) and counts==cfg['rows'],'complete ZIP rows')
    check(cfg['program']==sha(SCRIPT) and hashes=={t:sha(Path(s['path'])) for t,s in inputs.items()},'drift')
    save_new(manifest,dict(policy=policy,counts=dict(counts),dates=batches))
    print(dict(counts))

if __name__=='__main__':
    with external_output_lock(M/'持仓原包精度.lock'):
        replay()
