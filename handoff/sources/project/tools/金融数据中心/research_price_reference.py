"""Recheck split-basis OHLC against the frozen comparison files. Store only evidence, never trainability."""
from decimal import Decimal
from tempfile import TemporaryDirectory
from center import M,V,ROOT,guard,check,read,sha,external_output_lock,Path
from governance import WORK,RULE,PLAN
from normalize import connect
from evidence import save_new
from kibot_reference import BRANCH
from research_panel import RESULT,MASTER,STOCKS,AXIS
from research_span import CAL,config,VERSION,POLICY as BASE
from research_panel_check import PROOF
from research_qualification import REPORT as QR
from research_gp_packages import persist
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
REPORT=OUT/'日线四价复验.json'
K=WORK/'行情参照/Kibot-19fd7479ec3c7f02'
C=WORK/'行情参照/逐键交叉-d9b45daf290b45fb'
RAW=BRANCH/'raw/kibot/split'
YEARS=[str(y) for y in range(2014,2026)]
POLICY=dict(BASE,目标='补齐历史预热和研究期高低价与开盘的独立来源对照。复用已验收盘三口径，分开金额、历史身份及可得时点。',
 范围='2014–2025全体股票报价行，逐年核对全部4315份Kibot拆股请求原件及其历史日期。只取状态，保留原始行号，未配对行单列。',
 输入='冻结股票、历史主档、Q06三口径比对和拆股请求原始文件。价格文本按原精度对账。',
 判断规则='按代码与交易日核对开高低收。保留逐项精确相等、其他差异、超过1%及无合格参照。不拿最高或最低代替收盘。结合零量、换码及调整口径，缺失参照不判错。',
 容差='十进制精确相等。大于参照值1%仅作风险筛查，与Q06一致。绝不更新行情。',
 输出='逐笔保留永久编号、交易日、对照原件序号、开高低收差异位、其他调整口径、零成交及历史身份限制。无交易结果。',
 业务边界='Kibot日期是交易日，未证明历史可知时间或完整身份证据。拆股请求口径和实际可比性分别判断。开盘对照不等于成交或含分红收益。',
 独立验收='核对原件摘要、完整日期、旧拆股收盘及状态、分区所有键和重复，独立回放风险边界与覆盖。',
 失败恢复='按年校验分区，缺失的从原件建立，已完成的重验摘要。禁止回落到本机或改原件。')
def pin():
    refs={AXIS:'8f74acbe0688652fadfc79b3e130464d2b1bf545e5c70341794888eb3f9a0916',
        K/'核对索引.json':'7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7',
        C/'行情交叉范围.json':'c4e60d36623940a5ab0f266552c1254fdc6163a02f5824497bf1ecba072cd190'}
    index=read(K/'核对索引.json');ledger=K/'规则与范围.json'
    refs[ledger]=index['binding'];refs[K/'split.json']=index['receipts']['split.json'] if 'split.json' in index['receipts'] else index['receipts']['split']
    refs[K/'split.parquet']=read(K/'split.json')['sha256']
    roll=read(C/'行情交叉范围.json')
    axis=read(AXIS)['source'];refs[MASTER]=axis[str(MASTER)];refs[STOCKS]=axis[str(STOCKS)]
    files=sorted(p for p in read(STOCKS)['files'] if p in axis)
    check(len(files)==len(YEARS),'分区')
    paths={}
    for y,p in zip(YEARS,files):
        f=C/('stocks-'+y+'.json');r=read(f)
        check('year='+y+'/' in p and r['input']==axis[p],'分区绑定')
        paths[y]=[p,r['file'],r['counts']['rows']]
        refs[f]=roll['partitions'][f.name];refs[Path(p)]=axis[p];refs[Path(r['file'])]=r['sha256']
    check(all(sha(p)==v for p,v in refs.items()),'对照变动')
    return {str(p):v for p,v in refs.items()},paths
def original(db):
    src=read(K/'规则与范围.json')['sources']['split']
    check(len(src)==4315 and {p.stem for p in RAW.glob('*.csv')}==set(src),'证券范围')
    paths=[]
    for t,info in src.items():
        p=RAW/(t+'.csv')
        check(p.resolve().is_relative_to(ROOT) and p.stat().st_size==info['bytes'] and sha(p)==info['sha256'],'原始行情变动')
        paths.append(str(p))
    q=db.execute
    q("""create temp table src as select regexp_extract(filename,'/([A-Z]+).csv$',1) ticker,
        strftime(strptime(day,'%m/%d/%Y'),'%Y-%m-%d') as date,o,h,l,c,v from read_csv(?,header=false,delim=',',
        columns={'day':'varchar','o':'varchar','h':'varchar','l':'varchar','c':'varchar','v':'varchar'},filename=true)""",[paths])
    check({t:(n,a,b) for t,n,a,b in q('select ticker,count(*),min(date),max(date) from src group by 1').fetchall()}
          =={t:(i['rows'],i['first_date'],i['last_date']) for t,i in src.items()},'证券行范围')
    check(not q("""select 1 from src where not (regexp_full_match(o,'-?[0-9]{1,24}([.][0-9]{1,12})?') and
        regexp_full_match(h,'-?[0-9]{1,24}([.][0-9]{1,12})?') and regexp_full_match(l,'-?[0-9]{1,24}([.][0-9]{1,12})?'))
        or o is null or h is null or l is null or c is null or v is null limit 1""").fetchall(),'十进制范围')
    db.read_parquet(str(K/'split.parquet')).create_view('old')
    totals=q("""select count(*),countif(s.ticker is null or r.ticker is null),
       countif(s.c::decimal(36,12) is distinct from r.ref_close),
       countif((s.v::double=0) is distinct from (r.flags&16>0))
       from src s full join old r using(ticker,date)""").fetchall()[0]
    check(totals==(11859078,0,0,0),'全量原件日期与数值行')
    q("""create temp table ref as select ticker,date,o::decimal(36,12) op,h::decimal(36,12) hi,l::decimal(36,12) lo,
        ref_close cl,ordinal,flags from src join old using(ticker,date) where date between '2014-01-01' and '2025-12-31'""")
    q('drop table src')
    check(q('select count(*),count(distinct (ticker,date)) from ref').fetchall()[0]==(6307667,6307667),'拆股行重复')
def build(db,y,paths,binding):
    src,comp,n=paths[y];q=db.execute
    db.read_parquet(src,hive_partitioning=False).create_view('s',replace=True)
    db.read_parquet(comp,hive_partitioning=False).create_view('c',replace=True)
    for v in ['open','high','low','close']:
        strange=q(f"""select distinct {v},{v}::decimal(36,12) from s where {v} is null or
                      not regexp_full_match({v},'[0-9]{{1,24}}([.][0-9]{{1,12}})?')""").fetchall()
        check(all(t and Decimal(t)==num for t,num in strange),'原价精度')
    q("""create or replace temp table paired as select s.ticker,s.date d,c.permaticker::int id,c.identity_hint,c.alternative_key,
         c.split_state,c.raw_state,c.full_state,c.volume_state,c.primary_zero,c.zero_moving,r.ordinal,r.flags,
         s.open::decimal(36,12) so,s.high::decimal(36,12) sh,s.low::decimal(36,12) sl,s.close::decimal(36,12) sc,
         r.op,r.hi,r.lo,r.cl
         from s join c using(ticker,date) left join ref r using(ticker,date)""")
    def mask(test):
        return '+'.join(f'if({test.format(x=x,y=v)},{2**i},0)' for i,(x,v) in enumerate(zip(('so','sh','sl','sc'),('op','hi','lo','cl'))))
    eq=mask('{x}={y}');big=mask('100*abs({x}-{y})>abs({y})')
    q(f"""create or replace temp table evidence as select id,d,identity_hint,alternative_key,ordinal,
       case when flags&15=0 then ({eq})::utinyint end same_bits,
       case when flags&15=0 then ({big})::utinyint end large_bits,
       split_state,raw_state,full_state,volume_state,primary_zero,zero_moving
       from paired""")
    check(q("""select count(*),count(distinct (id,d)),countif(id is null or left(d,4)!=?),
        countif(case when ordinal is null then 'ABSENT' when same_bits is null then 'BAD_REFERENCE'
           when same_bits&8>0 then 'EXACT' when large_bits&8>0 then 'OVER_ONE_PERCENT'
           else 'OTHER_DIFFERENCE' end is distinct from split_state),
        countif(same_bits&large_bits>0) from evidence""",[y]).fetchall()[0]==(n,n,0,0,0),'逐笔核对')
    stats=list(q("""select count(*),count(ordinal),count(same_bits),countif(same_bits=15),countif(same_bits&14=14),
         countif(large_bits&14>0),countif(primary_zero),countif(identity_hint='HISTORY_DIFFERS') from evidence""").fetchall()[0])
    with TemporaryDirectory(dir=OUT) as tmp:
        files=persist(db,Path(tmp),[('四价证据','evidence','id,d')])
        save_new(Path(tmp)/'摘要.json',dict(binding=binding,year=y,stats=stats,files=files,eligible=False))
        Path(tmp).rename(OUT/y)
def run():
    guard(OUT,10<<30);OUT.mkdir(parents=True,exist_ok=True)
    refs,paths=pin()
    cfg=dict(program=sha(SCRIPT),source=refs,version=RULE,snapshot=V,manual=VERSION,plan=sha(PLAN),paths=paths,policy=POLICY)
    binding=save_new(OUT/'依据.json',cfg)
    parts={};total=[0]*8
    with connect() as db:
        if any(not (OUT/y).exists() for y in YEARS):original(db)
        for y in YEARS:
            guard(OUT,6<<30);f=OUT/y/'摘要.json'
            if not f.parent.exists():build(db,y,paths,binding)
            d=read(f)
            check(d['binding']==binding and d['year']==y and sha(f.parent/'四价证据.parquet')==d['files']['四价证据.parquet'],'读回')
            parts[y]=sha(f);total=[x+t for x,t in zip(d['stats'],total)]
            print(y,d['stats'],flush=True)
    check(total[0]==18420390,'总数')
    doc=dict(binding=binding,parts=parts,stats=total,columns=['all','same_code','reference','ohlc','hlc','large_hlc','zero','other_symbol'],eligible=False,applied=0)
    print(REPORT,save_new(REPORT,doc),total,flush=True);check(read(REPORT)==doc,'回读')
if __name__=='__main__':
    with external_output_lock(M/'首批日线对照.lock'):run()
