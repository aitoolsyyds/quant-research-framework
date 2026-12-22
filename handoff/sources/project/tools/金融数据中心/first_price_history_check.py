"""Independent historical-symbol check from the daily files with DuckDB, without using the saved match list as input."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import sys

from center import check, sha, read, M, V, guard, external_output_lock
from governance import WORK, PLAN, RULE
from evidence import save_new
from normalize import connect
from first_price_history import OUT as HISTORY, ALIASES, POLICY as BASE
from first_price_tape import OUT as TAPE, FIRST
from first_price_review import PLAN_ID
from event_tape import ROOT
from security_timeline import FILES
from daily_tape_identity import HASH

SCRIPT = Path(__file__)
OUT = WORK/'首日历史代码独立核对'/sha(SCRIPT)[:16]/HISTORY.name
POLICY = dict(BASE, 独立验收='按永久编号重取首个有效区间，从原文本按来源日期及全码关联，另查原始行情索引，不使用匹配输出构造查询对象。')
QUERY = """
with daily as (
 select filename,sym,total,dt from read_csv(?,header=true,delim='|',quote='',null_padding=true,
   auto_detect=false,columns={'dt':'VARCHAR','sym':'VARCHAR','short':'VARCHAR','exempt':'VARCHAR','total':'VARCHAR','venue':'VARCHAR'},filename=true)
 where sym is not null
)
select t.n,t.side,t.role,t.d,t.sym,
 case when t.d < ? then 'UNSUPPORTED' when t.file is null then 'PENDING'
      when a.sym is null then 'NO_SYMBOL' when cast(a.total as decimal(38,10))>0 then 'POSITIVE' else 'ZERO' end as status
from targets t left join daily a on t.file=a.filename and t.sym=a.sym and replace(t.d,'-','')=a.dt
order by 1,2,3
"""

def verify(name):
    check(len(name)==16 and all(x in '0123456789abcdef' for x in name),'版本号')
    dest = OUT/name/'复核.json'
    guard(dest, 3<<30)
    source = HISTORY/name/'来源.json'
    result = source.with_name('历史代码.json')
    manifest = read(source)
    doc = read(result)
    queue = TAPE/'计划.json'
    quote = ALIASES.parent/'独立报价位置.json'
    periods = FILES/'periods.parquet'
    check(doc['binding']==sha(source) and manifest['program']==sha(SCRIPT.with_name('first_price_history.py'))
          and manifest['queue']==sha(queue)==PLAN_ID and manifest['plan']==sha(PLAN) and manifest['aliases']==sha(ALIASES)
          and read(ALIASES)['quotes']==sha(quote) and sha(FILES/'区间.json')==HASH
          and read(FILES/'区间.json')['files'][periods.name]==sha(periods),'来源摘要')
    files = {}
    for key,digest in manifest['files'].items():
        rec = TAPE/'逐日'/(key+'.json')
        check(sha(rec)==digest,'取件回执')
        if key.endswith('CNMS'):
            raw = ROOT/('CNMSshvol'+key[:10].replace('-','')+'.txt')
            check(sha(raw)==read(rec)['meta']['source']['sha256'],'日报摘要')
            files[key[:10]] = str(raw)
    raw_kb = read(quote)['quotes']['raw']
    records = {r['id']:r for r in doc['records']}
    base = read(queue)['boundary']
    counts = Counter()
    with connect() as db:
        db.execute('create table obs(n integer primary key, oldcode varchar, cur varchar, d varchar, e varchar)')
        db.executemany('insert into obs values (?,?,?,?,?)',[r[:5] for r in base])
        identities = db.execute("""select n,oldcode,cur,d,e,symbol_hint from obs
           join read_parquet(?) on security_id='SHARADAR:'||n and valid_from=e and valid_to>e""",[str(periods)]).fetchall()
        check(len(identities)==len(set(r[0] for r in identities))==len(records)==len(doc['records'])==1672,'范围')
        targets = []
        for n,old,cur,d,e,sym in identities:
            rec = records[n]
            for side,date in [('day',d),('first',e)]:
                check(date==rec[side]['date'],'日期')
                quote_row = raw_kb.get(sym,{}).get('values',{}).get(date)
                traded = bool(quote_row and not (quote_row[2]&7) and Decimal(quote_row[1][4])>0)
                check((rec[side]['kibot']=='POSITIVE')==traded,'独立行情')
                for role,code in [('symbol',sym),('old',old),('current',cur)]:
                    check(rec[role]==code,'代码')
                    targets.append((n,side,role,date,code,files.get(date)))
        db.execute('create table targets(n int,side varchar,role varchar,d varchar,sym varchar,file varchar)')
        db.executemany('insert into targets values (?,?,?,?,?,?)',targets)
        result_rows = db.execute(QUERY,[sorted({t[-1] for t in targets if t[-1]}),FIRST]).fetchall()
        check(len(result_rows)==len(targets)==10032,'命中重复')
        groups = Counter()
        for n,side,role,d,sym,state in result_rows:
            rec = records[n][side]
            check(rec['states'][role]==state,'逐项差异')
            if role=='symbol':
                counts[side+'_'+state]+=1
                groups[side,state,rec['states']['current'],rec['kibot']=='POSITIVE',bool(records[n]['prior'])]+=1
            if state in ('UNSUPPORTED','PENDING'):
                check(d not in doc['evidence'],'缺件错误归属')
            else:
                hit = doc['evidence'][d][sym]
                check(state==('NO_SYMBOL' if hit is None else 'POSITIVE' if hit['positive'] else 'ZERO'),'原行关联')
        check(all(doc['counts'][k]==v for k,v in counts.items()),'计数')
    dest.parent.mkdir(exist_ok=True,parents=True)
    data = dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(source),
        result=sha(result),intervals=sha(periods),quotes=sha(quote),checks=len(targets),records=len(records),counts=dict(counts),
        groups=[list(k)+[v] for k,v in sorted(groups.items())],eligible=False,corrected=0)
    print(dest,save_new(dest,data),len(targets),dict(counts),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'首日历史代码独立回查.lock'):
        verify(sys.argv[1])
