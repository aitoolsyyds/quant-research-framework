"""Independent fixed-point FX diagnostics on Parquet. Never promote a rounding hypothesis."""
import json,hashlib,sys
from pathlib import Path
from collections import Counter
from center import V,M,read,sha,guard,check,external_output_lock
from governance import WORK,RULE,PLAN,FIELDS
from evidence import acquisition,save_new
from normalize import connect
from quote_check import checked_manifest
from precision_raw import OUT as RAW
from precision_scan import OUT as SCAN
from fx_raw import OUT as FX,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'汇率分区复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='用固定点算术复核原包汇率诊断，并对待查项按原始四元主键、金额对、分档重新索引。',
 判断规则='乘积区间中心为 4ab+sign(a)，半宽为 2(|a|+b)，当 a 为零时半宽再加 1。均按四倍乘积量纲比较，b 为正汇率。',
 失败恢复='每个报告日期年份保留分组及例外键。复用前核摘要、原件和程序。新版本分开存。')
def band(a,b,div):
    q=f'({a}*r-{b}*1000)'
    threshold='r' if div else '1000'
    return f"""case when {q}=0 then '0'
        when 2*abs({q})<={threshold} then '1'
        when abs(4*{q}+sign({a}))<=2*(abs({a})+r)+if({a}=0,1,0)+2000 then '2'
        else '3' end"""
def classify():
    return f"""case when x is null and y is null then 'EMPTY'
         when x is null then 'NO_NATIVE' when y is null then 'NO_USD'
         when r is null or r<=0 then 'FX_INVALID'
         when x=0 and y=0 then 'ZERO'
         else ({band('y','x',True)})||({band('x','y',False)}) end"""
def controls(d):
    items=[(5,2,2000,'13'),(-5,-2,2000,'13'),(0,-1,1000,'22'),
           (7000,3501,2000,'23'),(1,0,2000,'13'),(12,120,10000,'30'),
           (-3000,-3,1000000,'03'),(0,0,10,'ZERO'),(1,None,111,'NO_USD'),(5,2,0,'FX_INVALID')]
    for x,y,r,s in items:
        got=d.execute(f'select {classify()} from (select ?::hugeint x,?::hugeint y,?::hugeint r)',[x,y,r]).fetchall()[0][0]
        check(got==s,'fixture '+repr((x,y,r,s,got)))
    return len(items)
def amount(c,scale):
    if scale==3:return f"(nullif({c},'')::decimal(30,3)*1000)::hugeint"
    return f"nullif({c},'')::hugeint"
def process(d,year,path,pairs,binding):
    d.read_parquet(str(path),hive_partitioning=False).create_view('src',replace=True)
    select=[]
    for a,b in pairs:
        scale=3 if a=='eps' else 0
        select.append(f"""select ticker,dimension,date,reportperiod,'{a}' item,
            {amount(a,scale)} x,{amount(b,scale)} y,{amount('fxusd',3)} r
            from src""")
    d.execute(f"""create or replace temp table scores as
          select ticker,dimension,date,reportperiod,item,
          case when r=1000 then 'ONE' when r>0 then 'POSITIVE' else 'INVALID' end bucket,
          {classify()} label from ({' union all '.join(select)})""")
    groups=d.sql("""select date[:4],dimension,item,bucket,label,count(*) from scores group by all order by all""").fetchall()
    check(all(k[0]==year for k in groups),'year partition')
    keys=d.sql("""select ticker,dimension,date,reportperiod,item,label from scores
        where label in ('NO_NATIVE','NO_USD','FX_INVALID','33')
        or (bucket='ONE' and label not in ('00','EMPTY','ZERO')) order by all""").fetchall()
    check(len(keys)==len(set(keys)),'duplicate key')
    digest=hashlib.sha256('\n'.join(sorted(json.dumps(k,ensure_ascii=False,separators=(',',':')) for k in keys)).encode()).hexdigest()
    return dict(binding=binding,groups=[list(k) for k in groups],exceptions=[len(keys),digest],keys=[list(k) for k in keys])

def run(trial):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    source=FX/'逐年汇总.json'
    base=read(source)
    tables=acquisition()['tables']
    info=tables['fundamentals']
    check(base['raw']==info['sha256'] and base['fields']==sha(FIELDS) and base['plan']==sha(PLAN)
          and base['program']==sha(SCRIPT.with_name('fx_raw.py')),'original')
    raw=RAW/'fundamentals.json'
    check(read(raw)['zip']==base['raw'] and read(RAW/'全表.json')['files']['fundamentals']==sha(raw),'raw precision')
    pairs=[(f['field'][:-3],f['field']) for f in read(FIELDS) if f['table']=='fundamentals'
        and f['field'].endswith('usd') and f['field']!='fxusd']
    check(len(pairs)==8,'currency fields')
    for part in read(raw)['parts'].values():
        for name in ['fxusd']+[n for pair in pairs for n in pair]:
            a=part['stats'][name]
            check(a['bad']==0 and a['integer_digits']<=23 and
                a['fraction_digits']<=(3 if name in ('eps','epsusd','fxusd') else 0),'unsafe precision')
    files=checked_manifest('fundamentals',tables)
    with connect() as d:
        tests=controls(d)
        binding=save_new(OUT/'绑定.json',dict(program=sha(SCRIPT),policy=POLICY,pairs=[list(k) for k in pairs],tests=tests,
             plan=sha(PLAN),snapshot=V,version=RULE,source=sha(source),measurements=sha(raw),parts=files))
        refs={}
        summary=Counter()
        kinds=Counter()
        suspect=Counter()
        dimensions=Counter()
        years=set()
        for s in sorted(files):
            p=Path(s)
            year=p.parent.name.split('=')[-1]
            if trial and year not in ('1990','2016','2025'):continue
            target=OUT/(year+'.json')
            check(year not in years,'non-unique year')
            years.add(year)
            if not target.exists():
                guard(OUT,2<<30)
                result=process(d,year,pairs=pairs,path=p,binding=binding)
                check(result['groups']==[r for r in base['groups'] if r[0]==year],'distribution '+year)
                check(result['exceptions']==base['exceptions'].get(year,[0,hashlib.sha256(b'').hexdigest()]),'keys '+year)
                check(sha(p)==files[s],'data drift')
                save_new(target,result)
            a=read(target)
            check(a['binding']==binding and a['groups']==[r for r in base['groups'] if r[0]==year],'year drift')
            digest=hashlib.sha256('\n'.join(sorted(json.dumps(k,ensure_ascii=False,separators=(',',':')) for k in a['keys'])).encode()).hexdigest()
            check([len(a['keys']),digest]==a['exceptions']==base['exceptions'].get(year,[0,hashlib.sha256(b'').hexdigest()]),'review drift')
            refs[target.name]=sha(target)
            suspect.update(r[4] for r in a['keys'])
            for _,dim,n,which,label,count in a['groups']:
                summary[label]+=count
                kinds[which+'_'+label]+=count
                dimensions[dim]+=count
            if len(refs)%10==0:print(year,len(refs),sum(summary.values()),flush=True)
    print(len(refs),sum(summary.values()),dict(suspect),flush=True)
    if trial:
        check(len(refs)>=2,'not enough trial data')
        return
    expected=read(WORK/'覆盖边界/A05.json')['tables']['fundamentals']['groups']['dimension']
    check(dimensions=={k:v*8 for k,v in expected.items()} and sum(summary.values())==base['rows']*8,'coverage')
    print(save_new(OUT/'汇率分区.json',dict(binding=binding,parts=refs,dimensions=dict(dimensions),groups=dict(kinds),
          counts=dict(summary),review=dict(suspect),eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'汇率分区复核.lock'):run('--trial' in sys.argv)
