"""Attach observed price evidence only to the dependencies read by the frozen research methods."""
from tempfile import TemporaryDirectory
from research_price_reference import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
    save_new,RESULT,PROOF,QR,config,VERSION,YEARS,REPORT as PRICE,OUT as QUOTES,persist,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
REPORT=OUT/'逐窗口报价状态.json'
METHODS={'momentum_history':'73741f7d8079ad9dfc3ea1f533d524f0443e8f6bbc5713c069a999a415748145',
 'natr_history':'3d2393189b5180ea26a614d3f4858e9326d2539d8ac620f8a0291d8984fb9ba2',
 'roc_history':'05b9d1843bd17dc38922d3060fa93e6500d63b92cf5e6494816c6d8806464c8c',
 'price_grid':'d029d21389121651cc0ae2213689ba38e2849035b58124a0eb1a262d832bd2d0'}
PINS={PRICE:'3007469656676d1cb265cf2cea49d37665d84bd469e1266e0fc5d84fe480bd36',
      RESULT:'2b462a339b884218810fd600a77ac97887aa18280578a21bc96c3f6efec13262',
      PROOF:'a8443119d221acb24496b770c0fa94dd44cefcf4282f99cb722a06469a618ca4',
      QR:'60aa890feb7d5ed16cfb419065e4c76370f8cb3c5f29aa2c5a7c8da0d1c01fdc'}
BITS={1:'缺主报价',2:'缺同代码参照',4:'无效参照',8:'存在非大额差异',16:'存在超过1%差异',
      32:'主报价零量',64:'拆股日量零与非零不一致',128:'历史代码不同或重叠',256:'目标差异但未复权收盘相同',512:'历史关系待查'}
POLICY=dict(BASE,目标='将收盘、最高、最低及总回报收盘对照映射到实际输入窗口，保留模型观察全部位置。仅诊断输入，不取输出或未来标签。',
 范围='132个月末和2766个日频观察日，日频两用途共享证券观察键。按键保留资格日、时钟、变化及交易所疑点，保留旧观察集外的新增候选。',
 判断规则='ROC仅当日及十天前的拆股收盘。NATR起算日只用收盘，后续取完整高低收，2018新种子独立起算。动量按过去12个月末全部实际读取的含分红复权收盘。无报价仍保留状态。不得按同名代码推断证券连续。',
 输出='按观察年份落盘。两种日用与一种月用按实际角色标注，月度财报另按表单及金额证据检查。资格变动单列，未接入事后标签。',
 独立验收='按原始证券和交易日序列逆向逐位比较全部窗口，检查重置起点、月末与缺值、零量和变更。不能用样本覆盖率代替身份、时点、许可或正式放行。')
def paths():
    refs={**PINS,**{SCRIPT.parents[1]/'历史因子批次'/(k+'.py'):h for k,h in METHODS.items()}}
    files=[];obs=[]
    for p,years,name,key,items in [(PRICE,YEARS,'四价证据.parquet','files',files),(RESULT,YEARS[1:],'输入状态.parquet','file',obs)]:
        d=read(p);refs[p.parent/'依据.json']=d['binding']
        for y in years:
            f=p.parent/y/'摘要.json';refs[f]=d['parts'][y];v=read(f)
            check(v['binding']==d['binding'] and not v['eligible'],'分区绑定')
            path=f.parent/name;refs[path]=v[key][name] if key=='files' else v[key];items.append(str(path))
    check(all(sha(f)==h for f,h in refs.items()),'版本')
    return files,obs,{str(f):h for f,h in refs.items()}
def prepare(db,files,obs,days):
    q=db.execute;db.read_parquet(obs).create_view('obs')
    db.read_parquet(files).create_view('quotes')
    q('create temp table cal as select unnest(?) d,unnest(?) i',[days,list(range(len(days)))])
    q('create temp table ends as select max(i) i,row_number() over(order by max(i)) m from cal group by left(d,7)')
    q('create temp table roster as select distinct id from obs')
    check(days[0]=='2014-01-02' and days[1007]=='2018-01-02' and len(days)==3018,'种子')
    rows=[(r[0],r[1]=='month',r[2],r[10]) for r in read(QR)['rows']]
    q('create temp table alerts as select unnest(?) id,unnest(?) monthly,unnest(?) d,unnest(?) issue',[list(v) for v in zip(*rows)])
    check(q('select count(*),count(distinct (id,d,monthly)) from alerts').fetchall()==[(len(rows),len(rows))],'资格候选')
    def risk(x):
        if x=='full':
            risk="""case full_state when 'ABSENT' then 2 when 'BAD_REFERENCE' then 4 when 'OTHER_DIFFERENCE' then 8
                         when 'OVER_ONE_PERCENT' then 16 when 'EXACT' then 0 else error('full') end"""
        else:
            bits=8 if x=='close' else 14
            risk=f"""case when ordinal is null then 2 when same_bits is null then 4
                 else if((same_bits|large_bits)&{bits}!={bits},8,0)+if(large_bits&{bits}>0,16,0) end"""
        return f'({risk})'
    q("""create temp table grid as with legs as (select q.id,i,
        (if(primary_zero,32,0)+if(volume_state in ('PRIMARY_ZERO_ONLY','REFERENCE_ZERO_ONLY'),64,0)
        +if(identity_hint in ('HISTORY_DIFFERS','OVERLAP','NO_INTERVAL'),128,0)+if(identity_hint='REVIEW',512,0)) base,
        raw_state='EXACT' raw_ok,"""+','.join(risk(x)+' as r'+str(i) for i,x in enumerate(['close','hlc','full']))+"""
        from quotes q join roster using(id) join cal using(d))
        select id,i,i>=1007 later,"""+','.join(f'(base|r{i}|if(raw_ok and r{i}&24>0,256,0))::usmallint {k}'
           for i,k in enumerate(('roc','hlc','mom')))+' from legs')
    q("""create temp table prefixes as select id,i,roc,bit_or(if(i in (0,1007),roc,hlc)) over seq::usmallint natr,
         count(*) over seq::int n from grid window seq as
         (partition by id,later order by i rows between unbounded preceding and current row)""")
    q("""create temp table monthly_risk as select a.id,e.m+1 m,bit_or(a.mom) over seq::usmallint mom,
         count(*) over seq n from grid a join ends e using(i)
         window seq as (partition by a.id order by m range between 11 preceding and current row)""")
def build(db,y):
    q=db.execute
    q("""create or replace temp table p as select o.*,c.i,e.m,a.issue from obs o join cal c using(d)
       left join ends e using(i) left join alerts a using(id,d,monthly) where left(d,4)=?""",[y])
    q("""create or replace temp table monthly_flags as select p.id,p.d,count(g.mom) n,bit_or(g.mom) mask
          from (select * from p where monthly) p join ends e on e.m between p.m-12 and p.m-1
          left join grid g on g.id=p.id and g.i=e.i group by 1,2""")
    check(not q("""select 1 from monthly_flags f join p using(id,d) left join monthly_risk x on p.id=x.id and p.m=x.m
          where p.monthly and x.n is not null and (x.n!=f.n or x.mom!=f.mask) limit 1""").fetchall(),'月末累计')
    q("""create or replace temp table result as
       select p.id,p.d,p.monthly,p.asof_day,p.cutoff_utc,p.identity_hint,p.known_from,p.issue,
          p.a_state,p.b_state,p.a_change,p.b_change,p.a_zero,p.b_zero,
          if(p.monthly,coalesce(m.mask,0)|if(m.n!=12,1,0),coalesce(a.roc,1)|coalesce(b.roc,1))::usmallint a_risk,
          if(p.monthly,null,coalesce(b.natr,0)|if(coalesce(b.n,0)!=p.i-if(p.i>=1007,1007,0)+1,1,0))::usmallint b_risk,
          false eligible from p left join monthly_flags m on p.monthly and m.id=p.id and m.d=p.d
          left join prefixes a on not p.monthly and a.id=p.id and a.i=p.i-10
          left join prefixes b on not p.monthly and b.id=p.id and b.i=p.i""")
    check(q("""select count(*),count(distinct(id,d,monthly)),countif(a_risk is null or (b_risk is null)!=monthly),
         countif((a_risk&1=0)!=(a_state='PRESENT')),countif((a_risk&32>0)!=a_zero),
         countif(not monthly and (b_risk&1=0)!=(b_state in ('PRESENT','WARMUP'))),
         countif(not monthly and (b_risk&32>0)!=b_zero),count(known_from)
         from result""").fetchall()==[(read(RESULT.parent/y/'摘要.json')['rows'],)*2+(0,)*6],'状态或零量 '+y)
def run():
    guard(OUT,10<<30);OUT.mkdir(parents=True,exist_ok=True)
    files,obs,refs=paths();_,days=config()
    cfg=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,bits={str(k):v for k,v in BITS.items()})
    binding=save_new(OUT/'依据.json',cfg)
    parts={};total=0
    with connect() as db:
        if any(not (OUT/y).exists() for y in YEARS[1:]):prepare(db,files,obs,days)
        for y in YEARS[1:]:
            guard(OUT,6<<30);p=OUT/y/'核对.json'
            if not p.parent.exists():
                build(db,y)
                with TemporaryDirectory(dir=OUT) as tmp:
                    hashes=persist(db,Path(tmp),[('观察风险','result','monthly,id,d')])
                    n=db.execute('select count(*) from result').fetchall()[0][0]
                    save_new(Path(tmp)/p.name,dict(binding=binding,files=hashes,n=n,eligible=False));Path(tmp).rename(p.parent)
            v=read(p);check(v['binding']==binding and sha(p.parent/'观察风险.parquet')==v['files']['观察风险.parquet'],'年度复验')
            total+=v['n'];parts[y]=sha(p);print(y,v['n'],flush=True)
        check(total==7612689,'观察范围')
        doc=dict(binding=binding,parts=parts,observations=total,eligible=False,applied=0)
        print(REPORT,save_new(REPORT,doc));check(read(REPORT)==doc,'读回')
if __name__=='__main__':
    with external_output_lock(M/'首批日线对照.lock'):run()
