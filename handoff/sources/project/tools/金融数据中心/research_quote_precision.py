"""Independent reads of all matched split bars by original line. Precision diagnostics only."""
import csv,io,hashlib
from decimal import Decimal,localcontext
from tempfile import TemporaryDirectory
from research_price_reference import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
    save_new,MASTER,K,RAW,VERSION,YEARS,REPORT as PRICE,OUT as QUOTES,persist,POLICY as BASE,pin)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'四价独立读回'
REPORT=DEST/'小数差异.json'
POLICY=dict(BASE,目标='独立回读按代码日期配对的拆股请求原行。分开覆盖、原始精度和大额差异，不用收盘一致推定高低一致。',
 判断规则='从原CSV序号和证券主档读取实际日期，用十进制独立比较各价并核对价格关系、零量与方向。四位小数展示半单位只作量级提示，绝不按容差改为合格。',
 输出='逐日仅保存可比行的微小差异位和年度统计。原始差异仍保留。来源身份不明时不赋值。',
 独立验收='Python直接读取文件行号并复算，包括大于1%边界、零数、整量和OHLC关系；反查全部匹配、无对应及不合格参照，不复用SQL对照逻辑。')
def rows(symbol,item):
    src=(RAW/(symbol+'.csv')).read_bytes()
    check(hashlib.sha256(src).hexdigest()==item['sha256'],'原件')
    data=list(csv.reader(io.StringIO(src.decode('utf-8-sig')),strict=True))
    check(len(data)==item['rows'],'原始分母')
    return data
def evidence(db,paths,refs):
    for n,p in [('e',[str(QUOTES/y/'四价证据.parquet') for y in YEARS]),
              ('m',str(MASTER)),('s',[paths[y][0] for y in YEARS])]:
        db.read_parquet(p,hive_partitioning=False).create_view(n)
    for y in YEARS:
        f=QUOTES/y/'摘要.json';p=f.parent/'四价证据.parquet'
        refs[str(f)]=read(PRICE)['parts'][y]
        refs[str(p)]=read(f)['files'][p.name]
        check(sha(f)==refs[str(f)] and sha(p)==refs[str(p)],'证据')
    db.execute("""create temp table bound as select e.id,e.d,m.ticker,e.ordinal,e.same_bits,e.large_bits,
       e.primary_zero,e.volume_state,s.open,s.high,s.low,s.close,s.volume,e.split_state,e.raw_state,e.identity_hint
       from e join m on m.permaticker::int=e.id and m.price_role='stocks' join s on s.ticker=m.ticker and s.date=e.d""")
    check(db.execute("""select count(*),count(distinct (id,d)),count(ordinal),count(same_bits),
       countif(ordinal is null and (same_bits is not null or split_state!='ABSENT')) from bound""").fetchall()==
       [(18420390,18420390,5737540,5737538,0)],'全量关联')
def scan(db,target):
    inventory=read(K/'规则与范围.json')['sources']['split']
    rec=db.execute("""select ticker,ordinal,id,d,open,high,low,close,volume,same_bits,large_bits,primary_zero,volume_state
       from bound where ordinal is not null order by ticker,ordinal""")
    ticker=None;valid=0;invalid=0;names=0;threshold=Decimal('0.00005')
    with target.open('x',buffering=2**20) as out:
        while True:
            chunk=rec.fetchmany(25000)
            if not chunk:break
            for t,no,i,d,o,h,l,c,v,same,large,zero,status in chunk:
                if t!=ticker:
                    data=rows(t,inventory[t]);ticker=t;names+=1;prev=0
                check(no>prev,'原始行号');prev=no
                raw=data[no-1]
                mm,dd,yy=raw[0].split('/')
                check(yy+'-'+mm.zfill(2)+'-'+dd.zfill(2)==d and (Decimal(v)==0)==zero,'日期或零量')
                a,b,z,x,size=map(Decimal,raw[1:])
                if not (0<z<=min(a,x)<=max(a,x)<=b and size>=0 and size%1==0):
                    check(same is None and large is None and status=='BAD_REFERENCE','不合格参照')
                    invalid+=1;continue
                check(status==('BOTH_ZERO' if zero else 'REFERENCE_ZERO_ONLY') if not size else
                     status==('PRIMARY_ZERO_ONLY' if zero else 'BOTH_POSITIVE'),'零量冲突')
                eq=big=tiny=0
                for bit,s,k in zip((1,2,4,8),(o,h,l,c),(a,b,z,x)):
                    p=Decimal(s);delta=abs(p-k)
                    if not delta:eq+=bit
                    else:
                        if 100*delta>k:big+=bit
                        if delta<=threshold:tiny+=bit
                check(same==eq and large==big,'精确值或大差异')
                valid+=1
                out.write(f'{i},{d},{tiny}\n')
            if (valid+invalid)%500000==0:
                guard(target,4<<30);print(valid+invalid,flush=True)
    check((valid,invalid)==(5737538,2),'回放')
    return [valid,invalid,names]
def run():
    guard(OUT,9<<30);OUT.mkdir(parents=True,exist_ok=True)
    check(sha(PRICE)=='3007469656676d1cb265cf2cea49d37665d84bd469e1266e0fc5d84fe480bd36','前置')
    refs,paths=pin();refs[str(PRICE)]=sha(PRICE)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp,localcontext() as ctx:
        ctx.prec=60
        evidence(db,paths,refs)
        flat=Path(tmp)/'review.csv'
        counts=scan(db,flat)
        db.execute("""create temp table tiny as select * from read_csv(?,header=false,
            columns={'id':'int','d':'varchar','tiny':'utinyint'})""",[str(flat)])
        flat.unlink()
        check(db.execute("""select count(*),count(distinct(id,d)),countif(tiny&same_bits>0)
           from bound join tiny using(id,d) where same_bits is not null""").fetchall()==[(5737538,5737538,0)],'逐键读回')
        stats=[list(r) for r in db.execute("""select left(d,4),count(*),countif(same_bits&14=14),
            countif((same_bits|tiny)&14=14 and same_bits&14!=14),countif(same_bits&8>0 and same_bits&14!=14),
            countif(same_bits&8>0 and same_bits&14!=14 and (same_bits|tiny)&14!=14),
            countif(large_bits&14>0 and raw_state='EXACT'),countif(large_bits&14>0 and identity_hint='HISTORY_DIFFERS')
            from bound join tiny using(id,d) group by 1 order by 1""").fetchall()]
        files=persist(db,Path(tmp),[('细小差异','tiny','id,d')])
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,files=files,
          counts=counts,columns=['year','valid','hlc_equal','hlc_only_tiny','close_only','close_but_beyond_tiny','large_with_raw_close','large_symbol'],stats=stats,applied=0,eligible=False)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),counts,[sum(g) for g in list(zip(*stats))[1:]])
if __name__=='__main__':
    with external_output_lock(M/'拆股原件比对.lock'):run()
