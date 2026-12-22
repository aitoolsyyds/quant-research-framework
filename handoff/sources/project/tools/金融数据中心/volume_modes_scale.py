"""Test a rounding hypothesis inside one reference vendor, including positive controls."""
from collections import Counter
from fractions import Fraction
from decimal import Decimal
from datetime import date
from kibot_reference import BRANCH
from volume_modes import M,V,WORK,PLAN,RULE,REF,MANUAL,add,guard,check,read,sha,external_output_lock,connect,Path,TemporaryDirectory,persist,save_new
from volume_modes_windows import VERIFIED,PROOF,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2成交量精度假设'/sha(SCRIPT)[:16]
REPORT=OUT/'复权与整数精度.json'
POLICY=dict(BASE,目标='同源三口径有无正量不一致的全部代码日，比较价格比例与数值舍入相容性。',
 范围='每个命中代码全历史原始与拆股两口径交集及全复权同日记录，含非零正常对照和反例。',
 判断规则='四个价位均严格同一比例，未复权量除以该比例后在零与半个单位之间，拆股和全复权量均零，且相同比例存在正量对照、无半单位以外反例。边界不推断。',
 核验依据='原始行文本、交易日、同源两侧全价格和数量。区间检查不需要供应商采用某种特定舍入模式。',
 容差='正量对照只看绝对差是否不超过半个单位，分数精确比较。比例要求四价完全一致。不得用于纠正、价格资格或撤销原标志。',
 输出='逐日冲突与所有同代码可比对照，保留四价、数量和原件行号。按比例分组记录反例，不外推至其他时段。',
 独立验收='原文有理数比例、SQL 定点交叉相乘两条实现核对，验证样本外形态和同一代码不同比例反例。',
 完成条件='全部差异有相容性或未知记录。结果只描述口径，实际复权、交易身份、供应商意图及可用时间另证。')
def series(t,mode,cfg,pins):
    f=BRANCH/'raw/kibot'/mode/(t+'.csv')
    a=cfg['sources'][mode][t]
    add(pins,f,a['sha256'])
    out={}
    for i,line in enumerate(f.read_text(encoding='utf-8-sig').splitlines(),1):
        raw,*cols=line.split(',')
        m,d,y=map(int,raw.split('/'))
        key=date(y,m,d).isoformat()
        vals=[Fraction(x) for x in cols]
        check(key not in out and len(vals)==5 and vals[4].denominator==1,'日期或股数')
        out[key]=(i,vals,cols)
    check(len(out)==a['rows'],'数量')
    return out
def exact(a,b):
    if min(a[:4]+b[:4])<=0 or min(a[4],b[4])<0:return False,False,False
    ratio=b[3]/a[3]
    same=all(x*ratio==y for x,y in zip(a[:4],b[:4]))
    value=a[4]/ratio
    return same,abs(value-b[4])<=Fraction(1,2),0<value<Fraction(1,2)
def run():
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    pins={str(SCRIPT):sha(SCRIPT)}
    add(pins,VERIFIED,PROOF);add(pins,REF,read(VERIFIED)['source'][str(REF)])
    src=read(REF)
    assert0=[Fraction(1)]*5
    for scale,v,want in [(3,1,True),(2,1,False),(1,0,False),(3,2,False)]:
        check(exact(assert0[:4]+[v], [Fraction(scale)]*4+[0])[2]==want,'半单位边界')
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        k='异常和对照.parquet'
        db.read_parquet(add(pins,VERIFIED.parent/k,read(VERIFIED)['files'][k])).create_view('review')
        q=db.execute
        q('create temp table c as select * from review where vendor_conflict')
        sym=q('select distinct ticker from c order by 1').fetchall()
        rows=[]
        for t, in sym:
            a,b,f=[series(t,m,src,pins) for m in ('raw','split','full')]
            for d in sorted(a.keys()&b.keys()):
                ar,x,xc=a[d];br,y,yc=b[d]
                fr,z,_=f.get(d,(None,[None]*5,None))
                rows.append((t,d,ar,br,fr,*xc,*yc,str(z[-1]) if fr else None,*exact(x,y)))
        names='ticker d ar br fr ao ah al ac av bo bh bl bc bv fv same close_enough tiny'.split()
        casts=['varchar','varchar','int','int','int']+['decimal(18,9)']*4+['bigint']+['decimal(18,9)']*4+['bigint','bigint','boolean','boolean','boolean']
        check(all(Decimal(x).as_tuple().exponent>=-9 for row in rows for x in row[5:16] if x is not None),'精度')
        q('create temp table pairs as select '+','.join('unnest(?)::'+c+' as '+n for c,n in zip(casts,names,strict=True)),[list(x) for x in zip(*rows)])
        check(not q("""select 1 from pairs where least(ao,ah,al,ac,bo,bh,bl,bc)<=0 or
            same != (ao*bc=bo*ac and ah*bc=bh*ac and al*bc=bl*ac)
            or close_enough!=(2*abs(av*ac-bv*bc)<=bc) or tiny!=(av>0 and 2*av*ac<bc) limit 1""").fetchall(),'交叉乘积')
        q("""create temp table ratios as select *,case when same and bc%ac=0 then cast(bc/ac as bigint) end scale0 from pairs""")
        check(not q('select 1 from ratios where scale0 is not null and scale0*ac!=bc limit 1').fetchall(),'整数比例')
        q("""create temp table ctrl as select ticker,scale0,countif(bv>0 and close_enough) control_n,
            countif(bv>0 and not close_enough) counter_n from ratios where scale0 is not null group by 1,2""")
        q("""create temp table focus as select r.ticker,d,c.permaticker,c.identity_hint,c.modes,c.volume,
            r.ar,r.br,r.fr,av,bv,fv,r.same,r.tiny,scale0,control_n,counter_n,
            case when not same then 'PRICE_RATIO_DIFFERS'
              when av=0 or bv!=0 or fv!=0 then 'MODE_PATTERN_DIFFERS'
              when tiny and control_n>0 and counter_n=0 then 'ROUNDING_COMPATIBLE' else 'UNRESOLVED' end outcome,
            false eligible from ratios r left join ctrl using(ticker,scale0) join c on
            r.ticker=c.ticker and d=c.date and ar=raw_row and br=split_row and fr=full_row
            and av=raw_vol::bigint and bv=split_vol::bigint and fv=full_vol::bigint""")
        check(q('select count(*),count(distinct(ticker,d)) from focus').fetchall()==[(607,607)] and q('select count(*) from c').fetchall()==[(607,)],'冲突分母')
        stats=dict(cases=607,rows=len(rows),breakdown=[list(r) for r in q("""select ticker,outcome,scale0,control_n,counter_n,count(*) from focus group by all order by 1,2,3""").fetchall()],
            controls=[list(r) for r in q('select * from ctrl where counter_n>0 order by 1,2').fetchall()])
        files=persist(db,Path(tmp),[('差异原因','focus','ticker,d'),('同码对照','ratios','ticker,d')])
        for k,h in files.items():
            f=OUT/k
            if not f.exists():(Path(tmp)/k).rename(f)
            check(sha(f)==h,'回读')
        check(all(sha(Path(k))==h for k,h in pins.items()),'源文件变化')
        print(REPORT,save_new(REPORT,dict(source=pins,files=files,stats=stats,snapshot=V,version=RULE,plan=sha(PLAN),
            manual=sha(MANUAL),eligible=False,applied=False,policy=POLICY)),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'成交量精度假设.lock'):run()
