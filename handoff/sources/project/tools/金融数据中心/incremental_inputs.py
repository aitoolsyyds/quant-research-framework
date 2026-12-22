"""V2.2. Route changed observations to frozen research inputs. No signals or release."""
import csv,tempfile,sys
from pathlib import Path
from collections import Counter
from center import M,V,sha,guard,check,read,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from window_effect import OUT as SRC,POLICY as BASE
from window_effect_check import PROOF
from window_zip_check import FINAL,REPORT,basis
from gp_history_check import OUT as GP
SCRIPT=Path(__file__)
MANUAL=SCRIPT.with_name('现行执行手册.md')
VERSION='a0b72ebb23535cd3a3df32acf41f1300e49b1181b5291333f94ea4ce8853d1be'
OUT=WORK/'V2.2增量复验'/sha(SCRIPT)[:16]
FINAL_REPORT=OUT/'首批复验队列.json'
LANES={'price188':'ROC10','price77':'NATR14','month56':'MOM12_1','fiscal':'GP_AT'}
POLICY=dict(BASE,目标='两份真实历史快照之间，反查已登记首批输入的复核范围。保留缺值未变但输入变化的情况。',
 范围='2015–2025 年 528 个既有研究批次。日频和月频沿用原键。新增身份、未映射主档、财报新增候选和标签分别保留。',
 输入='已从两版原包重建的逐日数值标记、旧研究范围、主档变化和财报序号冲突清单。',
 输出='按年给出受影响用途、证券号、观察日、首次触发日期、原因和各月分母。其余记录未授予可用资格。',
 判断规则='任一依赖位新增、消失、相关数值或主档代码变化均触发。财报区分原窗口内的候选分支与冲突。数值为空不撤销依赖。',
 独立验收='用逐观察日正向依赖复算，逐键对比反向清单，再与独立重建的旧结果差集，防漏和扩散。')
def sources():
    guard(OUT,5<<30)
    check(sha(MANUAL)==sha(M/MANUAL.name)==VERSION and VERSION in Path('AGENTS.md').read_text(),'执行版')
    c,annual=basis()
    refs={p:sha(p) for p in [SRC/'窗口复查.json',PROOF,REPORT,GP/'归档核对.json']}
    check(list(refs.values())==['be8f02908b3c76ab0fefd70f44d858ae5451a58a7e6048a1dfa2a96e4e8f7027',
        'c28892f02964fd48937511ba9a437bd435a6a545b39c7b1af73ad9be5003e336',
        'dc05d932946cd898497fbceb428e9721ec1dc16e4e3881cb81e826755f6e26d8',
        'c33f98f88a4a672eb91c39bb3ce1e4bb06177cf137ec013dd143484735c9188d'],'历史版本')
    cfg=read(SRC/'范围.json')
    check(read(SRC/'窗口复查.json')['binding']==sha(SRC/'范围.json') and cfg['source']==sha(REPORT)
        and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V,'输入')
    parts=cfg['files']
    months={f'{y}-{m:02d}' for y in range(2015,2026) for m in range(1,13)}
    check(len(parts)==528 and {(v['month'],v['lane']) for v in parts.values()}=={(m,k) for m in months for k in LANES},'批次')
    for k,r in parts.items():
        check(k==r['scope']['batch'] and sha(Path(r['scope']['path']))==r['scope']['sha256'],'范围 '+k)
        if r['lane']=='fiscal':check(sha(Path(r['output']['path']))==r['output']['sha256'],'财报引用')
    check(all(sha(GP/k)==h for k,h in read(GP/'归档核对.json')['refs'].items()),'财报核对')
    check(sha(FINAL/'数值位置.bin')==read(REPORT)['file'] and len(c['days'])==3018 and c['days'][1007]=='2018-01-02','日历')
    for y,h in read(PROOF)['parts'].items():
        p=PROOF.parent/y/'复核.json'
        check(sha(p)==h and sha(p.parent/'影响.parquet')==read(p)['sha256'],'旧影响')
    return parts,c,dict(program=sha(SCRIPT),policy=POLICY,manual=VERSION,plan=sha(PLAN),snapshot=V,version=RULE,
         sources={str(k):v for k,v in refs.items()},unmapped={y:r['sources'] for y,r in annual.items()})

def create_events(db,c,path):
    days=c['days'];ends=sorted({d[:7]:i for i,d in enumerate(days)}.values())
    months={j:k for k,j in enumerate(ends)}
    db.execute('create temp table cal(d varchar,i integer,seed integer)')
    db.executemany('insert into cal values (?,?,?)',[(d,i,0 if i<1007 else 1007) for i,d in enumerate(days)])
    db.execute('create temp table symbols(id int,old_code varchar,new_code varchar)')
    db.executemany('insert into symbols values (?,?,?)',c['mapping'])
    data=(FINAL/'数值位置.bin').read_bytes()
    check(len(data)==len(days)*len(c['mapping']) and sorted(Counter(data).items())==list(map(tuple,read(REPORT)['flags'])),'位置总数')
    with path.open('x',newline='') as f:
        w=csv.writer(f);w.writerow(('id','purpose','i','source_i','mask'))
        for n,(sid,old,new) in enumerate(c['mapping']):
            row=data[n*len(days):(n+1)*len(days)]
            if not row.strip(b'\x00\x03'):continue
            prefix={}
            for i,b in enumerate(row):
                if b in (0,3):continue
                missing=b in (1,2)
                change=1 if b==1 else 2 if b==2 else 4
                if missing or b&4:
                    for j in (i,i+10):
                        if j<len(days):w.writerow([sid,'ROC10',j,i,change])
                if missing or b&12:
                    prefix.setdefault((i>=1007,change),i)
                if (missing or b&16) and i in months:
                    k=months[i]
                    for j in ends[k+1:k+13]:w.writerow([sid,'MOM12_1',j,i,change])
            for (late,change),i in prefix.items():
                for j in range(i,len(days) if late else 1007):w.writerow([sid,'NATR14',j,i,change])
    db.execute("""create temp table events as select id::int id,purpose,i::int i,min(source_i)::int first_hit,
       bit_or(mask)::int mask from read_csv(?,header=true) group by id,purpose,i""",[str(path)])

def fiscal(db):
    db.execute('create temp table refs(sid varchar,ord bigint,mask int)')
    keys=set()
    for file,tag in [('差异逐键.json',16),('冲突引用.json',32)]:
        for x in read(GP/file):
            if x['ordinal'] is not None and x['security_id']:keys.add((x['security_id'],x['ordinal'],tag))
    db.executemany('insert into refs values (?,?,?)',sorted(keys))

def annual(db,year,parts,dest,binding):
    q=db.execute
    for lane,purpose in LANES.items():
        rows=[v for v in parts.values() if v['lane']==lane and v['month'].startswith(year)]
        db.read_parquet([v['scope']['path'] for v in rows],hive_partitioning=False).create_view(lane,replace=True)
        if lane=='fiscal':
            db.read_parquet([v['output']['path'] for v in rows],hive_partitioning=False).create_view('legacy',replace=True)
    q("""create or replace temp table population as """+' union all '.join(
       f"""select '{purpose}' purpose,security_id,split_part(security_id,':',2)::int id,observation_date d,cutoff_utc from {lane}"""
       for lane,purpose in LANES.items()))
    expected={(LANES[v['lane']],v['month']):v['scope']['rows'] for v in parts.values() if v['month'].startswith(year)}
    observed=q("""select purpose,left(d,7),count(*),count(distinct(id,d)) from population group by all order by 1,2""").fetchall()
    check({(p,m):n for p,m,n,u in observed if u==n}==expected and len(expected)==48,'观察范围')
    check(not q("""select * from (select security_id,d,cutoff_utc from population where purpose='GP_AT'
        except all select security_id,observation_date,cutoff_utc from legacy) limit 1""").fetchall()
        and q('select count(*) from legacy').fetchone()[0]==sum(n for (p,m),n in expected.items() if p=='GP_AT'),'财报范围')
    q("""create or replace temp table fin as with links as (
        select security_id,observation_date d,unnest(annual_ordinals) ord from legacy
        union all select security_id,observation_date d,unnest(quarter_ordinals) ord from legacy)
        select security_id,d,bit_or(mask) mask from links l join refs r on l.security_id=r.sid and l.ord=r.ord group by all""")
    q("""create or replace temp table routed as
        select p.purpose,p.id,p.d,p.cutoff_utc,source.d first_day,
          (coalesce(e.mask,0)|coalesce(f.mask,0)|if(s.id is null or s.new_code is distinct from s.old_code,8,0))::int mask
        from population p left join cal c using(d) left join symbols s using(id)
        left join events e on e.id=p.id and e.i=c.i and p.purpose=e.purpose
        left join cal source on source.i=e.first_hit
        left join fin f on p.security_id=f.security_id and p.d=f.d and p.purpose='GP_AT'""")
    check(q('select count(*) from routed').fetchone()[0]==sum(expected.values()),'分母')
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        f=Path(tmp)/'复验.parquet'
        q('copy (select * from routed where mask<>0 order by purpose,id,d) to ? (format parquet,compression zstd)',[str(f)])
        db.read_parquet(str(f)).create_view('saved',replace=True)
        for l,r in [('saved','routed'),('routed','saved')]:
            check(not q(f'select * from {l} where mask<>0 except all select * from {r} where mask<>0 limit 1').fetchall(),'落盘')
        summary=q("""select purpose,left(d,7),count(*),countif(mask<>0),countif(mask&3<>0),countif(mask&4<>0),
          countif(mask&8<>0),countif(mask&16<>0),countif(mask&32<>0) from routed group by all order by 1,2""").fetchall()
        save_new(f.parent/'回执.json',dict(year=year,binding=binding,file=sha(f),summary=[list(r) for r in summary],eligible=False))
        f.parent.rename(dest)

def run(years):
    parts,c,meta=sources();OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'依据.json',meta)
    check(set(years)<=set(str(x) for x in range(2015,2026)),'年份')
    refs={};stats={}
    with connect() as db,tempfile.TemporaryDirectory(dir=OUT) as tmp:
        ready=False
        for y in years or list(map(str,range(2015,2026))):
            guard(OUT,5<<30);dest=OUT/y
            if not dest.exists():
                if not ready:create_events(db,c,Path(tmp)/'触发.csv');fiscal(db);ready=True
                annual(db,y,parts,dest,binding)
            m=dest/'回执.json';doc=read(m)
            check(doc['binding']==binding and doc['year']==y and doc['file']==sha(dest/'复验.parquet'),'断点')
            refs[y]=sha(m)
            for lane,month,*counts in doc['summary']:
                stats.setdefault(lane,Counter()).update(dict(zip('rows flagged presence value symbol fiscal conflict'.split(),counts)))
            print(y,flush=True)
    if len(refs)==11:
        check(sum(v['rows'] for v in stats.values())==15225378,'总数')
        print(save_new(FINAL_REPORT,dict(binding=binding,parts=refs,stats=stats,eligible=False,
          limits=['只看原有 528 个研究批次，计数按用途和观察键，不能视为独立证券数或通过量。',
            '主档变化保守传递。新增主体、未映射价格、财报新增和可用时点、收益观察期另核。'])),stats)
if __name__=='__main__':
    with external_output_lock(M/'增量窗口.lock'):run(sys.argv[1:])
