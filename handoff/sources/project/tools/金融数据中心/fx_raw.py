"""Compute independent FX diagnostics from all original CSV rows using unbounded integers."""
import csv,io,sys,zipfile,hashlib,json
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from center import V,M,read,guard,sha,check,external_output_lock
from governance import RULE,PLAN,WORK,SNAP,FIELDS
from evidence import acquisition,save_new
from precision_scan import POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'财报汇率原包'/sha(SCRIPT)[:16]
NAMES=('cashneq','debt','ebitda','ebit','eps','equity','netinccmn','revenue')
POLICY=dict(BASE,目标='按报告维度独立检验八项财报本币值和美元值的换算关系。',
 范围='整包 fundamentals，ARQ、ARY、ART、MRQ、MRY、MRT 分开。包括负数、零值、任一端缺失和科学计数。',
 业务边界='同一供应商内部勾稽。汇率 1 不证明报告币种为美元。相容不代表真实换汇时点、汇率和原金额已证实。',
 输入='原始 ZIP 与字段定义。每股收益按千分之一币种单位，金额按一单位，汇率按千分之一建对照假设。',
 输出='按 date 所属年份、维度、字段、汇率类别及两个方向的分档汇总。两种方向都不相容或单侧缺失等异常保留键摘要。',
 判断规则='0 精确，1 只在目标值半个末位内，2 需同时考虑输入、汇率和目标值的半末位，3 仍超界。前位是除汇率，后位是乘汇率。',
 核验依据='原始文本全量读取，用 Python 十进制与任意精度整数比较区间端点。另与标准分区逐组核对，异常按键比对。',
 容差='封闭区间保留恰好半单位边界。观察到的最细位数只用于检验候选舍入假设，未获舍入证据前禁止用作正式容差。',
 异常分类='空值分双空、缺本币、缺美元。零和非正汇率分开，两个方向均超界或汇率为一却数值不同的记录单列。',
 修复方法='回查原件与修订、报告币种、原始每股数、拆股、折算时点和汇率。保留精确文本及观察分档。',
 修复边界='不反推汇率改值，不以出现频数确定换汇方向，不因两个值同时为零而证实报告金额。',
 关联影响='B05、Q10 至 Q15、Q21 和 Q22。各原始金额、比率和每股数据独立列示。',
 独立验收='原 ZIP 任意精度整数区间运算对照固定点 SQL。逐年、逐维度、零、负、缺失、超界、恰在边界各自核对。',
 完成条件='每行八组换算均有诊断状态，超界回查键摘要核对，未核来源和方法继续待查。')
def milli(s):
    v=Decimal(s)*1000
    a=int(v)
    if a!=v:raise ValueError('precision')
    return a

def product_band(x,r,y,den):
    diff=abs(x*r-y*den)
    if not diff:return '0'
    if diff*2<=den:return '1'
    lo=(2*x-1)*(2*r+(1 if x<=0 else -1))
    hi=(2*x+1)*(2*r+(1 if x>=0 else -1))
    return '3' if lo>(2*y+1)*den*2 or hi<(2*y-1)*den*2 else '2'

def state(x,y,r):
    if x is None:return 'EMPTY' if y is None else 'NO_NATIVE'
    if y is None:return 'NO_USD'
    if r<=0:return 'FX_INVALID'
    if not x and not y:return 'ZERO'
    delta=abs(x*1000-y*r)
    if not delta:div='0'
    elif 2*delta<=r:div='1'
    else:
        a=(2*y-1)*(2*r+(1 if y<=0 else -1))
        b=(2*y+1)*(2*r+(1 if y>=0 else -1))
        div='3' if a>2000*(2*x+1) or b<2000*(2*x-1) else '2'
    return div+product_band(x,r,y,1000)

def tests():
    fixtures=[(None,None,0,'EMPTY'),(None,1,2,'NO_NATIVE'),(1,None,2,'NO_USD'),(0,0,0,'FX_INVALID'),
     (0,0,2000,'ZERO'),(5,5,1000,'00'),(2,1,2000,'03'),(1,2,2000,'30'),(1,2,500,'03'),
     (1,1,2000,'12'),(4000,2001,2000,'23'),(12000,9900,1000,'33'),(1000,1001,1000,'22'),
     (10000000000000000000000,10000000000000000000000,1000,'00')]
    for x,y,r,s in fixtures:
        got=state(x,y,r)
        check(got==s and state(-x if x else x,-y if y else y,r)==s,'fixture '+repr((x,y,r,s,got)))
    check(milli('1.5373094407542436e+19')==15373094407542436000000,'scientific')
    return len(fixtures)*2+1

def case_id(row,name,label):
    return json.dumps([*row,name,label],ensure_ascii=False,separators=(',',':'))
def digest(items):
    return hashlib.sha256('\n'.join(sorted(items)).encode()).hexdigest()

def run(trial):
    guard(OUT,2<<30)
    controls=tests()
    sig=acquisition()['tables']['fundamentals']
    item=read(SNAP)['fundamentals']
    path=Path(item['path'])
    check(sig['sha256']==sha(path),'raw archive')
    names=item['fields']
    check(set(k for k in names if k.endswith('usd'))=={n+'usd' for n in NAMES}|{'fxusd'},'definitions')
    positions=[(n,names.index(n),names.index(n+'usd'),milli if n=='eps' else int) for n in NAMES]
    ids=[names.index(s) for s in ['ticker','dimension','date','reportperiod']]
    fx=names.index('fxusd')
    groups=Counter()
    cases=defaultdict(list)
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as src:
        rd=csv.reader(io.TextIOWrapper(src,encoding='utf-8',newline=''),strict=True)
        check(next(rd)==names,'columns')
        for i,row in enumerate(rd,1):
            if len(row)!=len(names):raise ValueError('width')
            year=row[ids[2]][:4]
            dim=row[ids[1]]
            r=milli(row[fx]) if row[fx] else 0
            which='ONE' if r==1000 else ('POSITIVE' if r>0 else 'INVALID')
            for n,a,b,cast in positions:
                x=cast(row[a]) if row[a] else None
                y=cast(row[b]) if row[b] else None
                s=state(x,y,r)
                groups[(year,dim,n,which,s)]+=1
                if s in ('NO_NATIVE','NO_USD','FX_INVALID','33') or (which=='ONE' and s not in ('00','EMPTY','ZERO')):
                    cases[year].append(case_id([row[k] for k in ids],n,s))
            if trial and i==25000:break
            if i%500000==0:print(i,flush=True)
    print(i,len(groups),sum(map(len,cases.values())),flush=True)
    if trial:return
    check(i==sig['rows'] and sum(groups.values())==i*8 and sha(path)==sig['sha256'],'total or drift')
    OUT.mkdir(exist_ok=True,parents=True)
    data=dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,fields=sha(FIELDS),
        raw=sig['sha256'],tests=controls,rows=i,groups=[[*k,v] for k,v in sorted(groups.items())],
        exceptions={k:[len(v),digest(v)] for k,v in sorted(cases.items())},eligible=False)
    print(save_new(OUT/'逐年汇总.json',data))
if __name__=='__main__':
    with external_output_lock(M/'原始汇率.lock'):run('--trial' in sys.argv)
