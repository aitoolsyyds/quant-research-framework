"""Prove each report to security relationship separately, including key reuse and proposed boundary changes."""
import argparse
from collections import Counter,defaultdict
from itertools import chain
from pathlib import Path

from center import M,V,read,check,sha,guard,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new,acquisition
from security_timeline import FILES
from symbol_effective_check import OUT as COR
from daily_tape_identity import OUT as LAYER,POLICY as BASE,SCRIPT as BUILD,inputs
from event_history_check import load_index
from quote_check import raw_origin
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'报送日历史代码复验'/sha(SCRIPT)[:16]/LAYER.parent.name
POLICY=dict(BASE,目标='逐条核查候选时间区间与交易日的对应关系及每个角色的行情状态。',
    判断规则='按日期枚举原始区间，再应用已独立审计的三个边界。原始日期位图证明是否有行，十进制重放独立确定零量。',
    输出='完整分母、原键缺行及异码命中、同码误配风险、真正受到边界变动的日期、反例和复验摘要。')
def active(index,t,d):
    return sorted(row for start,end,row in index[t] if start<=d<end)

def relationships(db):
    raw=defaultdict(list)
    revised=defaultdict(list)
    switches={}
    for change in read(COR/'更正.json').values():
        for item in change['adjusted']:
            sid,symbol,lo,hi,issue,eligible=item
            check(not issue and eligible=='NO','更正范围')
            switches[sid,symbol]=lo,hi
    found=set()
    master={sid:(t,role) for sid,t,role in db.execute("select security_id,ticker,price_role from read_parquet(?)",
                  [str(FILES/'master.parquet')]).fetchall()}
    for sid,t,sym,a,b,issue,known,admitted in db.execute("""select security_id,ticker,symbol_hint,valid_from,valid_to,
            issue,known_from,eligible from read_parquet(?)""",[str(FILES/'periods.parquet')]).fetchall():
        key=sid,sym
        lo,hi=switches.get(key,(a,b))
        changed=(lo,hi)!=(a,b)
        if changed:
            check(key not in found,'重复修改')
            found.add(key)
        check(t==master[sid][0] and not known and admitted=='NO','非正式区间')
        row=(sid,t,master[sid][1],a,issue,changed)
        raw[sym].append((a,b,row))
        revised[sym].append((lo,hi,row))
    check(len(found)==6 and len(active(revised,'PROX','2002-03-26'))==2 and
          len(active(revised,'PROX','2002-03-27'))==1 and not active(revised,'NOMA','2025-10-31')
          and active(revised,'SWAG','2022-08-01')[0][0]!=active(revised,'SWAG','2024-11-11')[0][0],'有效日期和同码')
    for change in read(COR/'更正.json').values():
        old,new=change['adjusted']
        check(active(revised,old[1],change['old']) and not active(revised,old[1],change['revised']) and
              not active(revised,new[1],change['old']) and active(revised,new[1],change['revised']),'端点调整')
    return raw,revised
def stream(cursor):
    return chain.from_iterable(iter(lambda:cursor.fetchmany(8192),[]))

def run(n):
    folder=OUT/str(n)
    guard(folder,3<<30)
    tape,cfg=inputs(n)
    root=LAYER/str(n)
    src=root/'汇总.json'
    p=root/'区间查价.parquet'
    report=read(src)
    check(cfg==read(root/'范围.json') and sha(root/'范围.json')==report['binding'] and
        sha(p)==report['file'] and report['rows']==cfg['rows'],'身份层绑定')
    maps,days,index=load_index()
    offsets={d:i for i,d in enumerate(days)}
    masks={k:{s:int(m,16) for s,m in col.items()} for k,col in maps.items()}
    proof=acquisition()['tables']
    counts=Counter()
    cases=Counter()
    delta=[]
    zero={}
    with connect() as db:
        raw,revised=relationships(db)
        years={d[0] for d in db.execute("select distinct left(d,4) from read_parquet(?)",[str(tape)]).fetchall()}
        for table in ('stocks','funds'):
            _,flags,_,_=raw_origin(table,proof)
            zero[table]=set(db.execute("""select ticker,date from read_parquet(?,hive_partitioning=false)
                   where flags&16=16""",[[str(flags[y]) for y in years]]).fetchall())
        base=stream(db.cursor().execute("""select d,feed,symbol,stock,fund,kb from read_parquet(?)
               order by d,feed,symbol""",[str(tape)]))
        current=stream(db.cursor().execute("""select * from read_parquet(?) order by d,feed,symbol,security_id""",[str(p)]))
        for d,feed,s,stock,fund,kvol in base:
            hits=active(revised,s,d)
            prior=active(raw,s,d)
            if hits!=prior:delta.append([d,feed,s,[z[0] for z in prior],[z[0] for z in hits]])
            matches=hits or [(None,None,None,None,None,False)]
            for record in matches:
                sid,t,table,start,issue,changed=record
                if not sid:state='NO_INTERVAL'
                elif not table:state='NO_ROLE'
                elif not (masks[table][t]>>offsets[d])&1:state='NONE'
                elif (t,d) in zero[table]:state='ZERO'
                else:state='POS'
                if next(current,None)!=(d,feed,s,*record,state):
                    raise ValueError('候选不一致 '+d+' '+feed+' '+s)
            if len(hits)>1:mode='MULTIPLE';state='UNRESOLVED'
            elif not hits:mode='NO_INTERVAL'
            elif issue:mode='RESTRICTED'
            elif t==s:mode='SAME'
            else:mode='ALIAS'
            counts[feed,stock,fund,mode,state]+=1
            if stock==fund=='NONE':direct='NOT_FOUND'
            elif stock=='ZERO' or fund=='ZERO':direct='ZERO'
            else:direct='POS'
            cases[feed,direct,mode,state,kvol is not None]+=1
        check(next(current,None) is None and sorted([*k,v] for k,v in counts.items())==
            sorted(g[:6] for g in report['groups']) and sum(counts.values())==cfg['rows'],'分母与分类')
    check(sha(p)==report['file'] and sha(tape)==cfg['tape'] and sha(BUILD)==cfg['program'],'独立读取期间变化')
    folder.mkdir(parents=True,exist_ok=True)
    result=dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,source=sha(src),batch=n,
                rows=cfg['rows'],index=index,eligible=False,changes=delta,
                counts=[[*k,v] for k,v in sorted(cases.items())])
    path=folder/'核对.json'
    print(n,path,save_new(path,result),result['rows'],len(delta),flush=True)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('batch',type=int,choices=range(1,5))
    with external_output_lock(M/'报送日历史代码复核.lock'):run(parser.parse_args().batch)
