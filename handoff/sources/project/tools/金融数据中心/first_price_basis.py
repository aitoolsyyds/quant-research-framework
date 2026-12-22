"""Attribute observations to security intervals and compare quote conventions without filling gaps."""
from fractions import Fraction
from pathlib import Path
from collections import Counter,defaultdict
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import acquisition,save_new
from quote_check import checked_manifest
from normalize import connect
from first_price_filings import REPORT as INDEX
from first_price_reconcile import DOCUMENT
from first_price_filings_check import PROOF
from first_price_history import ALIASES
from first_price_disclosure import REPORT as SEC,POLICY as BASE
from first_price_joint import REPORT as EARLY
from security_timeline import FILES
SCRIPT=Path(__file__)
OUT=WORK/'首价原始口径与同码占用'/sha(SCRIPT)[:16]
REPORT=OUT/'逐日.json'
CACHE=ALIASES.parent/'独立报价位置.json'
MASTER=FILES/'master.parquet'
POLICY=dict(BASE,目标='区分候选证券、观察日同码在册证券及独立行情文件的实际覆盖。核对次日未复权收盘和拆股口径。',
    范围='全部117个正量报送，17个已判应有缺行、26个重点复核余项、38个同码在册和36个当日无独立正量。',
    判断规则='按永久号与历史区间提取当日占用方及次交易日候选方。分别保存历史与现代码的三套独立档案。仅未复权对未复权，拆股对拆股比较，不对齐近似倍数。',
    输出='逐案保留原值、原行、供应商未复权/拆股收盘比值、拆股与存托比变动、当日与后日对照及上轮判定。保留所有分歧。',
    独立验收='重读行情原包和Kibot原文件，核对首日缺行、同码主体当日价格、后日实值、拆股日期和价格比较。代码或交易量匹配不得替代证券身份。',
    修复边界='收盘相同不代表开高低或复权可靠。无独立证据不得用次日价格、同码其他类股、现代码或累计乘数推填。')
def cmp(row,quote,field):
    if quote is None:return 'NO_REFERENCE'
    return 'EXACT' if Fraction(row[field])==Fraction(quote[1][3]) else 'DIFFERENT'

def run():
    guard(OUT,3<<30)
    check(sha(PROOF)=='bb7e334d54bdc2b04c580884aa2a3772fc1aa30314ffa6a32e01eaf6e6d06406'
        and sha(INDEX)==read(PROOF)['source'] and read(PROOF)['plan']==sha(PLAN)
        and sha(DOCUMENT)=='70a26412877f960308fe7681879a5af942dd72c5df0b832dd21de7ac7a8c937d'
        and sha(ALIASES)=='5ad4ffb9fda23748609304dad08202547e7a588e361548b3ae575844404a51b6'
        and sha(CACHE)==read(ALIASES)['quotes'] and sha(MASTER)==read(FILES/'区间.json')['files']['master.parquet']
        and sha(SEC)=='939a825e0b07a27b0eabfb547c07ae4cda9f34347034386cbd50d478f79310c2'
        and sha(EARLY)=='dedfc43e0e25b6242ebaeac171aea9bdc762b680df9f96839ce8212109d9672e','绑定')
    src=read(INDEX)
    reports=read(DOCUMENT)
    quotes=read(CACHE)['quotes']
    decisions={v['id']:v['state'] for v in read(SEC)['cases']}
    decisions.update({v['id']:v['classification'] for v in read(EARLY)['result']})
    vset=[v for v in src['records'] if v['report']=='POSITIVE']
    ids={v['id'] for v in vset}
    check(len(vset)==len(ids)==117 and ids=={v['id'] for v in reports['records'] if v['day']['states']['symbol']=='POSITIVE'},'正量')
    source=acquisition()['tables']
    with connect() as db:
        for table in ('stocks','actions'):
            db.read_parquet(list(checked_manifest(table,source)),hive_partitioning=False).create_view(table)
        db.read_parquet(str(MASTER)).create_view('master')
        db.execute('create temp table obs(n integer, security_id varchar, ticker varchar, cik varchar, d varchar, e varchar, previous varchar)')
        db.executemany('insert into obs values(?,?,?,?,?,?,?)',[(v['id'],'SHARADAR:'+str(v['id']),v['ticker'],v['cik'],v['day'],v['first'],v['prior'][0][0] if v['prior'] else None) for v in vset])
        check(db.execute('select count(distinct n) from obs join master using(security_id,ticker,cik) where e=lo').fetchall()==[(117,)],'证券')
        occupants={n:dict(id=s,ticker=t,cik=c,classes=m) for n,s,t,c,m in db.execute('select o.n,h.security_id,h.ticker,h.cik,h.categories from obs o join master h on h.security_id=o.previous and o.d between h.lo and h.hi').fetchall()}
        check(len(occupants)==38,'同码')
        db.execute("""create temp table wanted as select n,ticker,d as dt from obs union all select n,ticker,e from obs
            union all select n,h.ticker,d from obs join master h on previous=h.security_id""")
        data=db.execute('select n,s.* from stocks s join wanted w on w.ticker=s.ticker and w.dt=s.date')
        cols=[x[0] for x in data.description][1:]
        prices={(n,v[0],v[1]):dict(zip(cols,v)) for n,*v in data.fetchall()}
        check(len(prices)==155,'核对日线')
        events=defaultdict(list)
        for n,d,a,b in db.execute("""select n,date,action,value from actions join obs using(ticker)
            where date>=d and action in ('split','adrratiosplit') order by 1,2,3,4""").fetchall():
            events[n].append([d,a,b])
    results=[]
    for v in vset:
        n,t,h,d,e=[v[k] for k in ('id','ticker','symbol','day','first')]
        check((n,t,d) not in prices,'观察日')
        price=prices[n,t,e]
        check(reports['evidence'][d][h]['positive'],'正量原件')
        occ=occupants.get(n)
        if occ:
            check(len(v['prior'])==1 and occ['id']==v['prior'][0][0],'原在册')
            occ.update(same_issuer_id=occ['cik']==v['cik'],price=prices[n,occ['ticker'],d])
        series={}
        for code in sorted({h,t}):
            series[code]={}
            for mode in ('raw','split','full'):
                f=quotes[mode].get(code)
                series[code][mode]=dict(digest=f['digest'],day=f['values'].get(d),first=f['values'].get(e)) if f else None
        state=decisions.get(n)
        group='gap' if state=='G' else 'review' if state else 'prior' if occ else 'solo'
        def ref(mode):return (series[h][mode] or {}).get('first')
        results.append(dict(id=n,group=group,state=state or 'D',ticker=t,symbol=h,cik=v['cik'],day=d,first=e,occupant=occ,
            daily=reports['evidence'][d][h],quotes=series,next_price=price,actions=events[n],eligible=False,
            split_to_raw=str(Fraction(price['close'])/Fraction(price['closeunadj'])),
            next_raw=cmp(price,ref('raw'),'closeunadj'),next_split=cmp(price,ref('split'),'close')))
    groups=Counter(y['group'] for y in results)
    check(groups=={'gap':17,'review':26,'prior':38,'solo':36},'分组')
    counts={g:{k:dict(Counter(y[k] for y in results if y['group']==g)) for k in ('next_raw','next_split')} for g in groups}
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,program=sha(SCRIPT),
        refs={str(f):sha(f) for f in [INDEX,PROOF,DOCUMENT,SEC,EARLY,CACHE,ALIASES,MASTER]},
        manifests={t:source[t]['manifest'] for t in ('stocks','actions')},rows=results,groups=dict(groups),counts=counts,eligible=False,corrected=0)
    print(save_new(REPORT,result),groups,counts)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
