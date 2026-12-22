"""Q20/Q21. Compare original GP trial dependency lists with B07 and raw frozen inputs. No valuation."""
from pathlib import Path
from collections import Counter
from center import guard,check,read,sha,V,M,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from field_lookup import Review
from field_state import OUT as IX,POLICY as BASE_POLICY
from quality import Q
from gp_lineage import gp,lib
from requirement_check import OUT as VALID
from requirement_bridge import OUT as MAP

SCRIPT=Path(__file__)
OUT=WORK/'毛利资产逐键沿革'/sha(SCRIPT)[:16]
POLICY=dict(BASE_POLICY,
    目标='在既有归档里分别识别键变更、数值变化和独立来源冲突的实际引用。',
    范围='仅 JKP153:gp_at 月末 v1 的 132 份试算和已绑定财报，未覆盖其他组件或演算。',
    业务边界='同一永久编号下的更名仅列参照。资产只看被采用的期末。备选分支或无值不得作为已影响数值。',
    输入='试算原件、归档财报、实际分支序号、修订及 B07 例外、最新冻结主档、公司行动和财报原文。',
    输出='差异主键、代码证据、关联次数、原件冲突影响、回溯完整性及待查项。',
    判断规则='原键对齐，另按永久编号核对更名及事件，逐字段原文比较。保留缺失和日期变化，不跨期间补齐。',
    核验依据='原件摘要、历史主键、原分区和行号。按证券、时点、分支和序号回看是否选用。',
    异常分类='冲突、改名候选、同键不同金额、改期或消失、备选引用、未选中、缺值。',
    修复方法='隔离旧引用，复核经济主体、财报、单位和历史时间，保留当时版本，独立审批后再处理。',
    关联影响='只报告命中的已归档分支，未命中不代表披露正确，未验证的交易资格不据此恢复。',
    独立验收='原版 list_contains 反查与展开后的实际引用对照，按新旧全键和四字段复读。原例外另由原始回执重建。',
    完成条件='132 月、全部引用、每条差异及旧核查已用记录一致。仍未解决的业务差异分开保留。')

def material():
    prior=Q/'Q21_gp_lineage.json'
    s=read(prior)
    index=lib/'公共输入/财报/毛利资产-v1/版本索引.json'
    old=Path(read(index)['pins']['财报版本']['path'])
    check(sha(index)==read(gp/'输入.json')['pins'][str(index)] and sha(old)==s['facts'],'事实源')
    check(sha(gp/'输入.json')==s['binding'] and sha(Path(s['file']))==s['sha256'],'试算原核查')
    check(sha(VALID/'独立复核.json')=='1450e222242ab1ee6d41609bcd126922d4e9d57037d20155e297cb57922a1f4a','需求复核')
    spec,=[x for x in read(MAP/'组件关联.json') if x['source_id']=='JKP153:gp_at']
    paths=[prior,index,old,Path(s['file']),gp/'输入.json',VALID/'独立复核.json',MAP/'组件关联.json',SCRIPT]
    months=[]
    for year in range(2015,2026):
        for n in range(1,13):
            month=f'{year}-{n:02}'
            f=gp/(month+'.parquet')
            r=f.with_suffix('.json')
            b=read(r)
            check(b['binding']==s['binding'] and b['sha256']==s['monthly'][month]==sha(f)
                  and b['path']==str(f) and b['month']==month,month)
            paths.extend([r,f])
            months.append(str(f))
    review=Review()
    src={'fundamentals':[],'actions':[],'tickers':[]}
    parts={}
    for k,v in review.cfg['parts'].items():
        if v['table'] not in src:continue
        data=Path(v['path'])
        check(sha(data)==v['sha256'],k)
        src[v['table']].append(str(data))
        paths.append(data)
        if v['table']!='fundamentals':continue
        ref=IX/k/'分区.json'
        bits=IX/k/'标记.parquet'
        paths.append(ref)
        check(sha(ref)==review.doc['parts'][k] and (sha(bits) if bits.exists() else None)==read(ref)['digest'],k)
        if bits.exists():
            paths.append(bits)
            parts[k]=(str(data),str(bits))
    return s,spec,dict(months=months,old=str(old),current=src,parts={k:list(v) for k,v in parts.items()},
        paths={str(f):sha(f) for f in paths},policy=POLICY,review=review.digest,
        rules={k:v for k,v in review.cfg['rules']['fundamentals'].items() if (v['label']=='E' or k=='CANDIDATE') and
               set(v['fields'])&{'assets','gp','cor','revenue'}})

def compare(q,meta):
    q('create temp table obs as select * from read_parquet(?)',[meta['months']])
    q('create temp table fact as select * from read_parquet(?)',[meta['old']])
    q("""create temp table links as select security_id,observation_date,route,reason,exact,reportperiod anchor,'ARY' branch,unnest(annual_ordinals) ordinal from obs
        union all select security_id,observation_date,route,reason,exact,reportperiod,'ARQ',unnest(quarter_ordinals) from obs""")
    src=meta['current']
    q("""create temp table pool as select ticker,'SHARADAR:'||permaticker security_id
         from read_parquet(?,hive_partitioning=false) where "table"='fundamentals'""",[src['tickers']])
    n,t,p=q('select count(*),count(distinct ticker),count(distinct security_id) from pool').fetchone()
    check(n==t==p,'主档一对一')
    q("""create temp table paired as select f.*,p.ticker as latest,s.ticker is not null as present,s.assets assets_new,
        s.revenue revenue_new,s.cor cor_new,s.gp gp_new from fact f left join pool p using(security_id)
        left join read_parquet(?,hive_partitioning=false) s on s.ticker=p.ticker and f.dimension=s.dimension and f.date=s.date
        and f.reportperiod=s.reportperiod""",[src['fundamentals']])
    q("""create temp table changes as select *,
        case when latest is null then 'NO_ID' when not present then 'NO_KEY'
        when latest<>ticker then 'SYMBOL' else 'FIELD' end category
        from paired where not present or latest<>ticker or assets is distinct from assets_new
        or cor is distinct from cor_new or gp is distinct from gp_new or revenue is distinct from revenue_new""")
    q("""create temp table action as select a.ticker,a.contraticker,a.date,a.action from read_parquet(?,hive_partitioning=false) a
        join (select distinct ticker,latest from changes where category='SYMBOL') x
        on a.ticker=x.latest and a.contraticker=x.ticker and a.action='tickerchangefrom'""",[src['actions']])
    q("""create temp table audit(ticker varchar,dimension varchar,date varchar,reportperiod varchar,flags bigint,part varchar,line bigint)""")
    bits=sum(v['bit'] for v in meta['rules'].values())
    for key,(raw,flags) in meta['parts'].items():
        q("""insert into audit select ticker,dimension,date,reportperiod,mask&?,?,ordinal
         from read_parquet(?,file_row_number=true,hive_partitioning=false) f join read_parquet(?,hive_partitioning=false) x
         on f.file_row_number=x.ordinal where mask&?<>0""",[bits,key,raw,flags,bits])
    q("""create temp table impact as select a.*,p.ordinal,p.security_id,p.assets,l.observation_date,l.route,l.exact,
        case when l.ordinal is null then 'NO_REFERENCE' when l.exact is null then 'NO_VALUE'
        when l.branch<>l.route then 'ALTERNATE_BRANCH' when l.anchor<>a.reportperiod then 'EARLIER_WINDOW'
        else 'CHOSEN_PERIOD' end as use_type
        from audit a left join paired p on a.ticker=p.latest and a.date=p.date and a.dimension=p.dimension
        and a.reportperiod=p.reportperiod left join links l on p.ordinal=l.ordinal""")

def records(q,sql,args=None):
    c=q(sql,args or [])
    names=[d[0] for d in c.description]
    return [dict(zip(names,row)) for row in c.fetchall()]

def review(q,s,spec):
    n,keys,values,wrong=q("""select count(*),count(distinct(security_id,observation_date)),count(exact),
        countif(source_id<>'JKP153:gp_at' or formula_version<>? or (exact is null)<>(reason<>'VALUE')
        or (exact is not null and (case when route='ARQ' then len(quarter_ordinals)<>4 else len(annual_ordinals)<>1 end)))
        from obs""",[spec['formula_version']]).fetchone()
    check(n==keys==s['rows'] and wrong==0,'试算范围')
    facts,u,v=q('select count(*),count(distinct ordinal),count(distinct (ticker,dimension,date,reportperiod)) from fact').fetchone()
    check(facts==u==v==q('select count(*) from paired').fetchone()[0],'事实键')
    links,pairs,matched,anchors=q("""select count(*),count(distinct (l.security_id,observation_date,branch,l.ordinal)),count(f.ordinal),
        countif(exact is not null and branch=route and f.reportperiod=anchor) from links l left join fact f
        on l.ordinal=f.ordinal and l.security_id=f.security_id and f.dimension=l.branch""").fetchone()
    check(links==pairs==matched and anchors==values,'引用完整性')
    check(q("""select count(*) from (select l.security_id,l.observation_date from links l join fact f using(ordinal)
        where exact is not null and route=branch group by 1,2 having countif(reportperiod=anchor)<>1)""").fetchone()==(0,),'期末锚点')
    prefix="""select ticker,date,dimension,reportperiod,observation_date,exact,use_type from """
    old=prefix+'read_parquet(?)'
    new=prefix+"impact where flags&1<>0"
    for a,b in [(old,new),(new,old)]:
        check(not q('('+a+') except all ('+b+')',[s['file']]).fetchall(),'原资产引用差异')
    diff=records(q,"""select ticker,latest,category,count(*) n,countif(present and (gp is distinct from gp_new or revenue is distinct from revenue_new
       or cor is distinct from cor_new or assets is distinct from assets_new)) changed from changes group by 1,2,3 order by all""")
    check(not any(v['changed'] for v in diff if v['category']=='SYMBOL'),'改名伴随金额变化')
    use=records(q,"""select category,count(*) refs,count(distinct (observation_date,l.security_id)) observations,
        countif(exact is not null and branch=route) chosen_refs,
        count(distinct(observation_date,l.security_id)) filter(exact is not null and branch=route) chosen_observations
        from changes c left join links l using(ordinal) where observation_date is not null group by 1 order by 1""")
    delta=records(q,"""select ticker,latest,dimension,date,reportperiod,security_id,ordinal,category,assets,assets_new,gp,gp_new,
          cor,cor_new,revenue,revenue_new from changes order by ticker,ordinal""")
    action=records(q,'select * from action order by all')
    cases=records(q,'select * from impact order by all')
    chosen=[r for r in cases if r['use_type']=='CHOSEN_PERIOD']
    check(len(chosen)==5 and all(r['flags']&96 for r in chosen),'选中期间')
    return dict(facts=facts,observations=n,with_value=values,links=links,anchors=anchors,
        same_key=facts-sum(v['n'] for v in diff if v['category']!='FIELD'),counts=Counter(z['category'] for z in delta),
        usage=use,candidate_keys=q('select count(*) from audit where flags&1<>0').fetchone()[0],distinct_conflict_keys=q('select count(*) from audit where flags & (~1)<>0').fetchone()[0],
        selected=Counter(x['ticker'] for x in chosen),actions=action,groups=diff),delta,cases

def run():
    guard(OUT)
    s,spec,meta=material()
    with connect() as db:
        compare(db.execute,meta)
        summary,changes,cases=review(db.execute,s,spec)
    check(sha(SCRIPT)[:16]==OUT.name and meta==material()[2],'变更')
    OUT.mkdir(exist_ok=True,parents=True)
    refs={k:save_new(OUT/k,v) for k,v in [('来源.json',meta),('差异逐键.json',changes),('冲突引用.json',cases)]}
    obj=dict(plan=sha(PLAN),snapshot=V,version=RULE,refs=refs,summary=summary,eligible=False,
        limits='更名和主档同源，未证明身份连续性。数值版本差异和独立来源冲突分列。引用不证明数值改变，禁止按此修改历史或放行。')
    p=OUT/'归档核对.json'
    print(p,save_new(p,obj),{k:v for k,v in summary.items() if k not in ('actions','groups')},len(summary['actions']))
if __name__=='__main__':
    with external_output_lock(M/'需求状态.lock'):run()
