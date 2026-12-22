"""Recompute the two axes in integer units from original ZIPs and the quarter's independently checked index."""
from collections import Counter,defaultdict
from pathlib import Path
from center import M,guard,read,sha,check,external_output_lock,V
from evidence import save_new,acquisition
from governance import WORK,RULE,PLAN,SNAP
from normalize import connect
from holding_precision import OUT as PRECISION,raw,number,TYPES,AXES
from form13_quarter_axes import OUT as AXIS,KEYS,DAY,base,REVIEW,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'季度原件汇总重算'/sha(SCRIPT)[:16]/AXIS.parent.name
REPORT=AXIS/'勾稽/汇总.json'
POLICY=dict(BASE,目标='不使用上游 SQL 分组重算两方向八种持仓合计。',
 输入='供应商原包与已验连续季度清单、原件逐键检查层、管理人时间及版本风险。')
def inputs():
    report=read(REPORT)
    check(sha(REPORT)=='4e6871a104b2fd0d0adb3bcf12ba789ca1fc1a3954c231d64258d73e8c842bf3'
      and report['binding']==sha(AXIS/'范围.json') and base()==read(AXIS/'范围.json')
      and all(sha(REPORT.parent/k)==h for k,h in report['files'].items()),'双向明细')
    prior=PRECISION/'原包回读.json'
    data=read(prior)
    check(sha(prior)=='d85467495350d378fec9c334647e800e7d5c7d51b21e249976c65f1e8dbc3e27'
         and data['policy']==sha(PRECISION/'范围.json') and data['dates'][DAY]==sha(PRECISION/(DAY+'.json')),'季度连续核查')
    proof=acquisition()['tables']
    config=read(SNAP)
    expected=read(PRECISION/'范围.json')['files']
    check(all(sha(Path(config[n]['path']))==h==proof[n]['sha256'] for n,h in expected.items()),'原包')
    return config,expected
def rows(t,config):
    for d,records,columns in raw(t,config[t]):
        if d==DAY:
            yield from records
            return
    raise ValueError(t+' missing quarter')
def summarize(s,vals):
    n,absent,hints,outside,edge,risk,blocked,v,u,dv,du=vals
    result=[n,absent,hints,outside,edge,risk,blocked,v-s[1],u-s[2],
           v+dv-s[1] if n and not absent else None,u+du-s[2] if n and not absent else None]
    check(n==s[0],'count')
    return result
def verify_axis(db,name,groups,config):
    key,suffix=AXES[name]
    parts,whole=[db.read_parquet(str(REPORT.parent/(name+'-'+k+'.parquet'))).fetchall() for k in ('parts','entire')]
    cols={(v[0],v[1]):list(v[2:]) for v in parts}
    full={v[0]:list(v[1:]) for v in whole}
    check(len(full)==len(whole) and len(cols)==len(parts)==8*len(whole),'分组完整')
    stats=Counter()
    for line in rows(name,config):
        record=dict(zip(config[name]['fields'],line,strict=True))
        code=record[key]
        total=[0]*11
        for kind in TYPES:
            v=groups.pop((code,kind),[0]*11)
            prefix=kind.lower()
            s=(int(record[prefix+suffix]),number(record[prefix+'value'])*100000,number(record[prefix+'units'])*100)
            expected=summarize(s,v)
            check(cols.pop((code,kind))==expected,'逐类 '+name+' '+code+' '+kind)
            for i,n in enumerate(v):total[i]+=n
            if v[0] and not v[1]:
                stats['complete_bins']+=1
                if abs(expected[-2])>50000:stats['value_outside']+=1
                if abs(expected[-1])>50:stats['units_outside']+=1
        amount=number(record['totalvalue'])*100000
        result=summarize((total[0],amount,0),total)
        check(full.pop(code)==result[:8]+[result[9]],'逐键总额 '+name+' '+code)
        stats['rows']+=1
        stats['keys']+=total[0]
        if not total[1]:
            stats['comparable']+=1
            if abs(result[9])>50000:stats['total_outside']+=1
    check(not cols and not full and not groups and stats['keys']==2557930,'未核')
    return dict(stats)
def run():
    guard(OUT,3<<30)
    config,hashes=inputs()
    people={p['vendor']['id']:(bool(p['risks']),not p['candidate']) for p in read(REVIEW/'管理人.json').values()}
    detail={}
    for t,i,kind,d,v,u in rows('holdings',config):
        key=(i,t,kind)
        check(key not in detail and d==DAY,'原始键')
        detail[key]=(number(v)*100000,number(u)*100)
    check(len(detail)==2557930,'范围')
    print('原包逐键',len(detail),flush=True)
    groups=[defaultdict(lambda:[0]*11),defaultdict(lambda:[0]*11)]
    with connect() as db:
        cursor=db.execute('select investorid,ticker,securitytype,method,numeric_test,cash_delta,unit_delta,n_shared,classes from read_parquet(?)',[str(KEYS)])
        while chunk:=cursor.fetchmany(32768):
            for i,t,kind,how,status,dv,du,shared,classes in chunk:
                v,u=detail.pop((i,t,kind))
                flagged,blocked=people[i]
                risk=flagged or (shared or 0)>0 or (classes or 0)>1
                expected='NO_LINK' if dv is None else 'OUTSIDE' if abs(dv)>50000 or abs(du)>50 else 'BOUNDARY' if abs(dv)==50000 or abs(du)==50 else 'INSIDE'
                check(expected==status and (dv is None)==(du is None)==(how=='UNPAIRED'),'数值边界')
                for x in (groups[0][t,kind],groups[1][i,kind]):
                    x[0]+=1;x[1]+=dv is None;x[2]+=how in ('OPTION_ID','SHARE_TYPE')
                    x[3]+=status=='OUTSIDE';x[4]+=status=='BOUNDARY';x[5]+=risk;x[6]+=blocked
                    x[7]+=v;x[8]+=u;x[9]+=dv or 0;x[10]+=du or 0
        check(not detail,'全键')
        stats={t:verify_axis(db,t,g,config) for t,g in zip(('holdings_ticker','holdings_investor'),groups,strict=True)}
    OUT.mkdir(parents=True,exist_ok=True)
    dest=OUT/'独立双向.json'
    print(dest,save_new(dest,dict(version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,program=sha(SCRIPT),
           source=sha(REPORT),originals=hashes,stats=stats,eligible=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'双向原包独立比较.lock'):run()
