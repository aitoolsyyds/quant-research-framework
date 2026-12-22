"""Trace actual archived input references without re-evaluating a factor or replacing a historical filing."""
from pathlib import Path
from collections import Counter,defaultdict
from center import guard,M,V,check,sha,read,external_output_lock
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import save_new
from fiscal_amounts import LK
from merger_case_review import REPORT as CASE,SCOPE,R,POLICY as BASE
from merger_periods import SCREEN
SCRIPT=Path(__file__)
OUT=WORK/'合并前报表历史引用'/sha(SCRIPT)[:16]
REPORT=OUT/'双向核对.json'
POLICY=dict(BASE,目标='逐个检查合并前财务原始键在旧试算实际输入以及所选分支内的使用，区分同报告期和其他期间。',
 范围='132个月归档、所有历史输入以及前述六种维度。按原始四列键及证券ID精确关联，反向核对同ID换码与同码不同ID。',
 判断规则='以原始历史序号查找所有引用。仅当历史记录有值且分支一致时称为所选分支，分开记录当期期末和其他窗口期。记录零值但不推断更正后数值。未匹配不等于无潜在影响。',
 输出='匹配的旧值、月度引用、分支状态和分组统计，保留所有匹配版本。无数值改变、无重新计算。',
 独立验收='按月度文件分别读取原始序号列表，另用SQL展开并双向对账。引用行数和去重股票月分别验证。')
def run():
    guard(OUT,3<<30)
    check(sha(CASE)=='e775306239b0c84c960d403180c47a430a4047204c84ad9a91fca31a7e016d55' and
          sha(LK/'依据.json')==read(LK/'回查/回读.json')['binding']=='b5085f2e262770d4e5655652a0e566540ab5bb77d16c384f07f2f80527893987','前序')
    cfg=read(LK/'依据.json')
    check(len(cfg['months'])==132 and all(sha(Path(k))==h for k,h in cfg['months'].items())
         and sha(Path(cfg['fact']['path']))==cfg['fact']['sha256'],'历史数据')
    d=read(R)
    check(d['screen']==sha(SCREEN) and d['plan']==sha(PLAN),'范围')
    items={tuple(x['key']):x for x in d['records']}
    pairs={tuple(p['mrq']):[tuple(q) for q in p['arq']] for p in d['pairs']}
    signal={a for arms in pairs.values() for a in arms}
    keys={tuple(x['key']) for x in read(SCOPE)['claims']}
    focused={a for k in keys for a in pairs[k]}
    hard={tuple(x['key']) for x in read(CASE)['audit']}
    check(hard<=focused<=signal<=items.keys(),'分组')
    def group(k):
        if k in hard:return 'ASSET_DISAGREEMENT'
        if k in focused:return 'OTHER_FILING_CASE'
        if k in signal:return 'OTHER_PAIR'
        return 'OUTSIDE_PAIRS'
    original={}
    trace=[]
    with connect() as db:
        db.read_parquet(list(cfg['months']),hive_partitioning=False).create_view('obs')
        db.read_parquet(cfg['fact']['path'],hive_partitioning=False).create_view('old')
        check(db.execute("select count(*),count(distinct(security_id,observation_date)),countif((exact is null)<>(modeled_ratio is null)) from obs").fetchone()==(346942,346942,0),'归档')
        check(db.execute("select count(*),count(distinct ordinal) from old").fetchone()==(327788,327788),'序号')
        db.execute("""create temp table target as select x[1] ticker,x[2] dimension,x[3] date,x[4] reportperiod,x[5] security_id
             from unnest(?::varchar[][]) c(x)""",([list(k)+[v['security_id']] for k,v in items.items()],))
        for ident,other in [('security_id','ticker'),('ticker','security_id')]:
            check(not db.execute(f"""select 1 from old h join target t using(dimension,date,reportperiod,{ident})
              where h.{other} is distinct from t.{other} limit 1""").fetchone(),'跨码需复核')
        db.execute("""create temp table subset as select t.*,o.ordinal from target t join old o using(ticker,dimension,date,reportperiod,security_id)""")
        db.execute("""create temp table expanded as select security_id,observation_date,route,exact,reportperiod anchor,'ARQ' branch,unnest(quarter_ordinals) as ordinal from obs
          union all select security_id,observation_date,route,exact,reportperiod,'ARY',unnest(annual_ordinals) from obs""")
        check(db.execute("""select count(*),count(distinct(e.security_id,observation_date,e.ordinal)) from expanded e join old o
              using(security_id,ordinal) where branch=dimension""").fetchone()==(1653630,1653630),'依赖')
        sql=db.execute("""select ordinal,observation_date,case when exact is null then 'NO_VALUE' when route<>branch then 'OTHER_BRANCH'
               when anchor=reportperiod then 'SAME_PERIOD' else 'WINDOW' end,exact='0'
               from expanded join subset using(security_id,ordinal) order by 1,2""").fetchall()
        for t,dim,day,period,sid,num,gp,asset,cur in db.execute('select ticker,dimension,date,reportperiod,security_id,ordinal,gp,assets,currency from old').fetchall():
            k=(t,dim,day,period)
            if k not in items:continue
            x=items[k]
            check(sid==x['security_id'] and str(num) not in original,'身份')
            values={'gp':gp,'assets':asset,'currency':cur}
            original[str(num)]=dict(key=list(k),security_id=sid,bucket=group(k),prior=values,changed=[c for c,v in values.items() if (v or '')!=x[c]])
        check(len(original)==db.execute("select count(*) from subset").fetchone()[0],'历史逐键')
        for file in sorted(cfg['months']):
            for sid,obs,route,exact,period,years,quarters in db.execute("""select security_id,observation_date,route,exact,reportperiod,annual_ordinals,quarter_ordinals from read_parquet(?)""",[file]).fetchall():
                for seq in (years or [])+(quarters or []):
                    old=original.get(str(seq))
                    if old is None:continue
                    check(old['security_id']==sid,'月度所属')
                    label='NO_VALUE' if exact is None else 'OTHER_BRANCH' if route!=old['key'][1] else 'SAME_PERIOD' if old['key'][3]==period else 'WINDOW'
                    trace.append((seq,obs,label,None if exact is None else exact=='0'))
        check(sorted(trace)==sql,'逐个引用')
    def stats(accepted):
        ids={int(i) for i,v in original.items() if tuple(v['key']) in accepted}
        touches=[row for row in trace if row[0] in ids]
        def unique(rows):return len({(original[str(i)]['security_id'],day) for i,day,reason,zero in rows})
        picked=[x for x in touches if x[2] in ('WINDOW','SAME_PERIOD')]
        current=[x for x in picked if x[2]=='SAME_PERIOD']
        return dict(keys=len(accepted),archived=len(ids),changed=sum(bool(original[str(i)]['changed']) for i in ids),
           references=len(touches),observations=unique(touches),selected=unique(picked),same=unique(current),
           stored_zero_same=unique([x for x in current if x[-1]]),uses=dict(Counter(x[2] for x in touches)))
    counts={label:stats(keys) for label,keys in [('all',set(items)),('signal',signal),('case',focused),('asset',hard)]}
    check(counts['asset']['selected']==11 and counts['asset']['same']==counts['asset']['stored_zero_same']==3,'代表观察')
    doc=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(CASE),scope=sha(SCOPE),
        prior=sha(LK/'依据.json'),periods=sha(R),original=original,trace=[list(x) for x in sorted(trace)],counts=counts,
        columns=['ordinal','observation_date','use','archived_zero'],eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,doc),counts)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
