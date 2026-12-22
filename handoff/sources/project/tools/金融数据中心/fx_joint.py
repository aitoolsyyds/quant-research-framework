"""Test whether a single hidden positive exchange rate could fit every pair on one report."""
import sys
from fractions import Fraction
from decimal import Decimal
from pathlib import Path
from collections import Counter,defaultdict
from center import V,M,read,sha,guard,check,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import acquisition,save_new
from normalize import connect
from quote_check import checked_manifest
from fx_raw import OUT as RAW
from fx_replay import OUT as REPLAY,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'财报汇率共用区间'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='检验同一份报表的本币、美元和汇率显示值可否共享一个原始正汇率。',
 范围='全部 6 种维度、8 组字段。汇率为一且各对表面相等的行用一作见证。其余逐行做约束求交。',
 判断规则='原币除以汇率等于美元的候选口径。把两端金额和汇率各放宽最后一位的一半，分正负做有理数闭区间求交。',
 核验依据='原包双向对照与标准分区键，逐行求共同区间。独立用端点有理数代回原始不等式，空集验证上下界冲突。',
 输出='汇率为一却有差异的每个原键、无交集的每个原键，含上下约束、缺口及精确端点。其余按年和维度汇总。',
 异常分类='非空区分显示汇率本身可行和需额外精度，单点区分界值，空集列为共同汇率假设冲突。不能由此认定原值错误。',
 容差='只检验明示的末位假设。闭区间含同点舍入边界，恰好相接不能推断实际规则。',
 失败恢复='按年和原分区固化，断点重验年度绑定与键。区间假设变更用新版本。',
 独立验收='独立端点代回及正负、零、单点相接、隐含汇率和不相容反例。核对每个报告维度的分母及上游例外键。')
def scale(s,eps):
    if not eps:return int(s)
    n=Decimal(s)*1000
    check(n==int(n),'eps precision')
    return int(n)
def intersection(r,values):
    check(r>0,'fx positive')
    low,high=(2*r-1,2000,'fxusd'),(2*r+1,2000,'fxusd')
    for field,x,y in values:
        for a,b in ((2*y-1,2*x+1),(-2*y-1,1-2*x)):
            if a<0:
                if (-b)*low[1]>low[0]*(-a):low=(-b,-a,field)
            elif b*high[1]<high[0]*a:high=(b,a,field)
    left,right=Fraction(*low[:2]),Fraction(*high[:2])
    # A second route evaluates both original product endpoints, with no division by y.
    def fails(q):
        a,b=q.numerator,q.denominator
        return {k for k,x,y in values if abs(a*y-b*x)*2>a+b}
    if left>right:
        lx,rx=fails(left),fails(right)
        check((high[2] in lx or left>Fraction(2*r+1,2000)) and
              (low[2] in rx or right<Fraction(2*r-1,2000)),'disjoint proof')
        state='DISJOINT'
    else:
        check(not fails(left) and not fails(right),'endpoint failure')
        state='POINT' if left==right else ('DISPLAY' if left<=Fraction(r,1000)<=right else 'HIDDEN')
    return state,[str(left),low[2],str(right),high[2]]
def controls():
    tests=[(1000,[(0,0)],'DISPLAY'),(2000,[(10,5)],'DISPLAY'),
           (1000,[(100,101),(100,99)],'POINT'),(1000,[(10000,10004)],'HIDDEN'),
           (1000,[(10000,10004),(10000,9996)],'DISJOINT'),
           (1000,[(1,10)],'DISJOINT'),(1000,[(10,0)],'DISJOINT')]
    for r,pairs,expected in tests:
        for sign in (-1,1):
            items=[(str(i),x*sign,y*sign) for i,(x,y) in enumerate(pairs)]
            check(intersection(r,items)[0]==expected,'intersection controls')
    return len(tests)*2

def examine(d,path,spec,pairs,binding):
    keys=defaultdict(list)
    for *pk,name,label in spec['keys']:
        check(label=='22','reassess new exception type')
        keys[tuple(pk)].append(name)
    d.read_parquet(str(path),hive_partitioning=False).create_view('src',replace=True)
    condition=' and '.join(f"({a}={b} or nullif({a},'')::decimal(30,3)=nullif({b},'')::decimal(30,3))" for a,b in pairs)
    check(d.sql('select count(*) from src where '+ ' or '.join(f"(({a}='')<>({b}=''))" for a,b in pairs)).fetchall()==[(0,)],'one-sided missing')
    d.execute(f"""create or replace temp view marked as select *,fxusd::decimal(8,3)=1 and ({condition}) direct from src""")
    dims=dict(d.sql('select dimension,count(*) from marked group by dimension').fetchall())
    states=Counter()
    for dim,count in d.sql('select dimension,count(*) from marked where direct group by dimension').fetchall():
        states[(dim,'ONE','SAME')]+=count
    cols=','.join(c for pair in pairs for c in pair)
    exceptions=[]
    q=d.execute(f'select ticker,dimension,date,reportperiod,fxusd,{cols} from marked where not direct order by 1,2,3,4')
    for row in q.fetchall():
        pk=row[:4]
        r=scale(row[4],True)
        values=[]
        for (n,_),a,b in zip(pairs,row[5::2],row[6::2],strict=True):
            if a!='':
                values.append((n,scale(a,n=='eps'),scale(b,n=='eps')))
        status,proof=intersection(r,values)
        bucket='ONE' if r==1000 else 'OTHER'
        states[(row[1],bucket,status)]+=1
        diff=[name for name,x,y in values if x!=y]
        if r==1000:
            check(diff and sorted(diff)==sorted(keys.pop(pk)),'key reconciliation')
        if r==1000 or status in ('POINT','DISJOINT'):
            exceptions.append(dict(key=list(pk),rate=row[4],status=status,interval=proof,changed=diff))
    check(not keys and sum(dims.values())==sum(states.values()),'full partition')
    return dict(binding=binding,states=[[*k,n] for k,n in sorted(states.items())],rows=dims,cases=exceptions)
def run(trial):
    guard(OUT,2<<30)
    controls_n=controls()
    source=REPLAY/'汇率分区.json'
    ref=read(source)
    params=read(REPLAY/'绑定.json')
    check(ref['binding']==sha(REPLAY/'绑定.json') and params['source']==sha(RAW/'逐年汇总.json') and
        params['program']==sha(SCRIPT.with_name('fx_replay.py')),'prior verification')
    pairs=params['pairs']
    files=checked_manifest('fundamentals',acquisition()['tables'])
    check(files==params['parts'] and len(pairs)==8,'inputs')
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'绑定.json',dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),
        policy=POLICY,input=sha(source),tests=controls_n))
    years={}
    totals=Counter()
    dims=Counter()
    alerts=Counter()
    with connect() as d:
        for s in sorted(files):
            path=Path(s)
            year=path.parent.name[5:]+'.json'
            if trial and year not in ('1996.json','2012.json','2025.json'):continue
            guard(OUT,1<<30)
            check(sha(REPLAY/year)==ref['parts'][year],'parent')
            p=OUT/year
            if not p.exists():save_new(p,examine(d,path,read(REPLAY/year),pairs,binding))
            a=read(p)
            check(a['binding']==binding and sha(path)==files[s],'drift')
            years[year]=sha(p)
            dims.update(a['rows'])
            for dim,g,k,n in a['states']:totals[g+'_'+k]+=n
            for case in a['cases']:
                if scale(case['rate'],True)==1000:alerts.update(case['changed'])
    print(len(years),dict(totals),dict(alerts))
    if trial:return
    check(alerts==ref['review'] and {k:v*8 for k,v in dims.items()}==ref['dimensions'],'completeness')
    print(save_new(OUT/'共用区间.json',dict(binding=binding,parts=years,states=dict(totals),
        dimensions=dict(dims),review=dict(alerts),eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'共同汇率.lock'):run('--trial' in sys.argv)
