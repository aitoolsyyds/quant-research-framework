"""SQL replay of both directions against the original vendor action keys and equity intervals."""
import argparse,csv,io,zipfile
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,read,sha,check,external_output_lock
from governance import PLAN,SNAP,WORK,RULE
from evidence import save_new,acquisition
from nasdaq_status import OUT as NS,SCOPE
from nasdaq_status_check import OUT as QA
from nasdaq_cross import OUT as SRC,POLICY as BASE
from symbol_effective_check import OUT as OV
from security_timeline import FILES
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'交易所双向关系复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='从行动 CSV 和交易所日表独立验证双向覆盖，查找交易日期相同但历史区间不相符的标的。',
    判断规则='按交易日和精确代码 SQL 连接，核双向边。只将公告更正作用在交易所代码的有效区间，保留其他事件日。交易所缺名称映射不外推。',
    输出='事件、候选身份、行动键、双向缺口、场所与区间疑点及原件序号。未证明历史资格者不得使用。')
def raw_actions(lo,hi):
    f=Path(read(SNAP)['actions']['path'])
    check(sha(f)==acquisition()['tables']['actions']['sha256'],'原始行动')
    original={}
    with zipfile.ZipFile(f) as z,z.open('actions.csv') as s:
        data=csv.DictReader(io.TextIOWrapper(s,encoding='utf-8-sig',newline=''),strict=True)
        for n,r in enumerate(data,1):
            if not lo<=r['date']<=hi:continue
            k=r['action']
            if k in ('delisted','voluntarydelisting','regulatorydelisting','exchangefrom'):kind='Issue Deletions'
            elif k in ('listed','exchangeto'):kind='Security Additions'
            elif k in ('namechangeto','tickerchangefrom'):kind='Name/Symbol Changes'
            else:continue
            key=tuple(r[t] for t in ['date','action','ticker','name','contraticker','contraname'])
            check(key not in original,'重复')
            original[key]=(n,kind)
    return original,sha(f)
def verify(lo,hi):
    guard(OUT,2<<30)
    folder=SRC/lo
    cfg=read(SRC/'规则.json')
    report=read(folder/'窗口.json')
    status=NS/(lo+'.json')
    proof=QA/(lo+'.json')
    check(cfg['version']==RULE and cfg['plan']==sha(PLAN) and cfg['snapshot']==V and sha(SCRIPT.with_name('nasdaq_cross.py'))==cfg['script']
        and report['rule']==sha(SRC/'规则.json') and report['proof']==sha(proof) and report['source']==sha(status)==read(proof)['window']
        and report['reverse']==sha(folder/'行动.json') and report['forward']==sha(folder/'状态.json'),'冻结')
    link=read(folder/'状态.json')
    acts=read(folder/'行动.json')
    data=read(status)['records']
    check(len(data)==len(link)==report['counts']['exchange'] and len(acts)==report['counts']['vendor'],'分母')
    check(sha(OV/'边界复核.json')==cfg['adjustments'] and sha(OV/'更正.json')==read(OV/'边界复核.json')['refs']['更正.json'] and
          sha(FILES/'区间.json')==cfg['periods'] and sha(FILES/'periods.parquet')==read(FILES/'区间.json')['files']['periods.parquet'],'时期')
    changes=read(OV/'更正.json')
    original,binding=raw_actions(lo,hi)
    check(len(original)==len(acts),'键覆盖')
    raw=[]
    for j,v in enumerate(acts):
        key=tuple(v['pk'])
        ordinal,kind=original.pop(key)
        dt,a,s,name,contra,cname=key
        after=dt
        for e in changes.values():
            if (dt,a,s,contra)==(e['old'],'tickerchangefrom',e['base'][1][1],e['base'][0][1]):after=e['revised']
        check([dt,after,s,kind]==[v[q] for q in ['original','effective','symbol','kind']] and not v['eligible'],'供应商日期与名称')
        raw.append((j,ordinal,s,dt,after,kind))
    check(not original,'覆盖缺失')
    points=[]
    for i,r in enumerate(data):
        check([r[0:2],r[2],r[3],r[5]]==[link[i][k] for k in ('row','day','symbol','kind')] and not link[i]['eligible'],'逐行')
        points.append((i,r[2],r[3],r[5]))
    with connect() as db:
        q=db.execute
        db.read_parquet(str(FILES/'periods.parquet')).create_view('segments')
        db.read_parquet(str(FILES/'edges.parquet')).create_view('vendor')
        q('create temp table seq(i integer, day_ varchar, t varchar, kind varchar)')
        db.executemany('insert into seq values (?,?,?,?)',points)
        q('create temp table action_rows(j integer, ordinal integer, t varchar, original_ varchar, revised varchar, kind varchar)')
        db.executemany('insert into action_rows values (?,?,?,?,?,?)',raw)
        q('create temp table verified as select * from segments')
        for e in changes.values():
            q("update verified set valid_from=? where security_id=? and valid_from=?",[e['revised'],e['security'],e['old']])
            q("update verified set valid_to=? where security_id=? and valid_to=?",[e['revised'],e['security'],e['old']])
        ids={tuple(r[:6]):r[6:] for r in q("select date,action,ticker,name,contraticker,contraname,security_id,phase from vendor where date>=? and date<=?",[lo,hi]).fetchall()}
        check(all(ids[tuple(x['pk'])]==(x['sid'],x['phase']) for x in acts),'永久编号')
        ambiguous=[];locators={}
        for period,clock,field,forward,back in [('segments','original_','original_ids','original_edges','original_events'),
          ('verified','revised','interval_ids','edges','events')]:
            cand=defaultdict(list)
            for i,s in q('select i,security_id from seq join '+period+' on symbol_hint=t and valid_from<=day_ and day_<valid_to order by 1,2').fetchall():
                cand[i].append(s)
            check(all(z[field]==cand[i] for i,z in enumerate(link)),'历史区间')
            edges=q('select i,j from seq join action_rows using(t,kind) where day_='+clock+' order by i,j').fetchall()
            check(edges==[(i,j) for i,r in enumerate(link) for j in r[forward]],'正向')
            check(sorted((j,data[i][:2]) for i,j in edges)==[(j,cell) for j,r in enumerate(acts) for cell in r[back]],'反向')
            if period=='verified':
                for i,z in enumerate(link):
                    js=z['edges']
                    check([j for j in js if acts[j]['sid'] in cand[i]]==z['consistent'],'身份')
                    if js and not z['consistent']:
                        ambiguous.append(dict(row=data[i][:2],date=z['day'],symbol=z['symbol'],event=z['kind'],interval=cand[i],
                            source_rows=[raw[j][1] for j in js],vendor_ids=[acts[j]['sid'] for j in js],eligible=False))
                    locators[str(i)]=[raw[j][1] for j in js]
        badvenue=[dict(page_row=data[i][:2],source_row=raw[j][1],event=data[i][5],symbol=data[i][3],market=acts[j]['pk'][5])
             for i,j in edges if acts[j]['pk'][1] in ('exchangeto','exchangefrom') and acts[j]['pk'][5]!='NASDAQ']
    stat=dict(exchange=len(data),vendor=len(acts),pairs=len(edges),with_interval=sum(bool(cand[i]) for i in range(len(data))),
        matched=len({i for i,j in edges}),matched_actions=len({j for i,j in edges}),conflicts=len(ambiguous),other_market=len(badvenue),
        changed=[data[i][:2] for i,r in enumerate(link) if r['edges']!=r['original_edges'] or r['interval_ids']!=r['original_ids']])
    check(stat['pairs']==report['counts']['combined'] and stat['matched']==report['counts']['with_action'] and
         stat['matched_actions']==report['counts']['reverse_hits'] and stat['with_interval']==report['counts']['with_interval']
         and stat['matched']-stat['conflicts']==report['counts']['cross'],'总数')
    out=OUT/(lo+'.json')
    rec=dict(version=RULE,snapshot=V,rule=POLICY,script=sha(SCRIPT),plan=sha(PLAN),window=sha(folder/'窗口.json'),archive=binding,stats=stat,
           conflicts=ambiguous,market_review=badvenue,source_numbers=locators,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    print(lo,save_new(out,rec),stat,flush=True)
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--windows',type=int,default=len(SCOPE))
    n=ap.parse_args().windows
    check(1<=n<=len(SCOPE),'窗口范围')
    with external_output_lock(M/'交易所关系复核.lock'):
        for lo,hi in SCOPE[:n]:verify(lo,hi)
