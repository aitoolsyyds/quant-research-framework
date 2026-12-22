"""Replay the Q02 scope from ZIP streams without the SQL classifier or implicit ticker substitutions."""
from collections import Counter,defaultdict
from pathlib import Path
from zipfile import ZipFile
import csv,io,sys
from center import M,guard,check,read,sha,external_output_lock
from evidence import acquisition,save_new
from governance import WORK,SNAP
from normalize import connect
from key_roles import RAW,OUT as ROLES,TABLES,config

SCRIPT=Path(__file__)
OUT=WORK/'主键角色独立核验'/sha(SCRIPT)[:16]/ROLES.parent.name
PROOF=OUT/'主键复查.json'

def stream(t,inv,proof):
    path=Path(inv[t]['path'])
    check(sha(path)==proof[t]['sha256'],'输入 '+t)
    with ZipFile(path) as z:
        member,=z.namelist()
        with z.open(member) as f:
            r=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
            check(next(r)==inv[t]['fields'],'字段')
            yield from r

def compare(db,t):
    q=db.execute("""select r.original_row,r.reason_mask,r.* exclude(original_row,reason_mask),
        d.* exclude(original_row,reason_mask) from read_parquet(?) r
        join read_parquet(?) d using(original_row,reason_mask) order by 1""",
        [str(RAW/t/'原始位置.parquet'),str(ROLES/t/(t+'.parquet'))])
    count=0
    while batch:=q.fetchmany(8192):
        count+=len(batch)
        yield from batch
    check(count==read(RAW/t/'范围.json')['indexed'],'比对范围')

def action_state(mask,action,ticker,sym,desc,date,pairs,changes):
    primary='PRIMARY_PRESENT'
    if mask&1: primary='NO_PRIMARY_CODE' if ticker=='N/A' else 'MISSING_PRIMARY'
    historical=action in ('tickerchangefrom','tickerchangeto','spacunitseparation')
    opening=action in ('initiated','listed')
    marker='MARKER_UNPROVED'
    if not mask&4: marker='NO_MARKER'
    elif historical or opening:
        if sym not in ('','N/A') and desc=='N/A': marker='C_SYMBOL'
    elif action in ('acquisitioncash','acquisitionelectcash') and sym=='N/A':
        marker='PRIVATE_OR_OTHER'
    elif action.startswith(('exchange','namechange','sicchange')):
        if sym=='N/A' and desc not in ('','N/A'): marker='C_ATTRIBUTE'
    elif action.endswith('delisting') or action in ('bankruptcyliquidation','delisted','dividend','adrratiosplit','split','spacmerger'):
        if sym==desc=='N/A': marker='C_SINGLE'
    peer='NO_PEER_GAP'
    if mask&2:
        peer='OTHER_PARTY'
        if opening:
            later=sum(1 for d in changes[ticker,sym] if d>=date)
            peer='NO_SWITCH' if not later else 'ONE_LATER_SWITCH' if later==1 else 'SEVERAL_LATER_SWITCHES'
        elif historical:
            side='tickerchangeto' if action=='tickerchangeto' else 'tickerchangefrom'
            peer='HISTORICAL_SYMBOL' if pairs.get((date,ticker,side))==sym else 'NO_SWITCH'
    risk='C' if marker.startswith('C_') and primary=='PRIMARY_PRESENT' and peer=='NO_PEER_GAP' else 'D'
    return marker,primary,peer,risk

def actions(db,rows,names):
    pairs={}
    changes=defaultdict(list)
    for d,a,t,_,_,s,_ in rows('actions'):
        if a in ('tickerchangefrom','tickerchangeto'):
            check((d,t,a) not in pairs,'同日重复')
            pairs[d,t,a]=s
            if a=='tickerchangefrom': changes[t,s].append(d)
    check(len(pairs)==26620,'双侧变更')
    records=compare(db,'actions')
    tags=Counter()
    for i,(d,a,t,n,_,s,label) in enumerate(rows('actions'),1):
        mask=int(t not in names)+2*int(s not in names and s not in ('','N/A'))+4*int('N/A' in (d,a,t,n,s,label))
        if not mask: continue
        answer=action_state(mask,a,t,s,label,d,pairs,changes)
        check(next(records)==(i,mask,d,a,t,n,s,label,d,a,*answer),'原行动 '+str(i))
        tags[answer[-1]]+=1
    check(not next(records,None),'额外行动')
    return dict(tags),changes

def index_events(db,rows,names):
    events=list(rows('sp500'))
    ledger=Counter()
    changes=defaultdict(list)
    for d,a,t,n,s,label,_ in events:
        if a in ('added','removed'): ledger[d,a,t,n,s,label]+=1
        if t not in names: changes[t].append((d,a,n))
    missing=compare(db,'sp500')
    total=Counter()
    for i,(d,a,t,n,s,label,_) in enumerate(events,1):
        mask=int(t not in names)+2*int(s not in names and s not in ('','N/A'))
        if not mask: continue
        refs=[code for bit,code in [(1,t),(2,s)] if mask&bit]
        ok=0
        for c in refs:
            history=sorted(changes[c])
            ok+=int(len(history)==2 and history[0][1]=='added' and history[1][1]=='removed'
                    and history[0][0]<history[1][0] and history[0][2]==history[1][2] and d in (history[0][0],history[1][0]))
        rev=ledger[d,'removed' if a=='added' else 'added',s,label,t,n]
        check(next(missing)==(i,mask,d,a,t,d,a,mask.bit_count(),ok,rev,'D'),'指数反向')
        total.update(dict(roles=len(refs),life=ok,reciprocal=int(rev==1),indexed=1))
    check(not next(missing,None),'指数余项')
    return dict(total)

def portfolios(db,rows,names):
    labels=defaultdict(set)
    periods=Counter()
    orphan={}
    for i,(d,t,n,*_) in enumerate(rows('holdings_ticker'),1):
        if t not in names:
            check((d,t) not in orphan,'汇总重键')
            labels[t].add(n)
            periods[t]+=1
            orphan[d,t]=i
    records=compare(db,'holdings')
    count=Counter()
    classes=defaultdict(set)
    for i,(t,manager,kind,d,_,_) in enumerate(rows('holdings'),1):
        if t in names: continue
        check(next(records)==(i,1,t,manager,kind,d,d,len(labels[t]),periods[t],kind,(d,t) in orphan,'D'),'持仓原件')
        count[d,t]+=1
        classes[d,t].add(kind)
    check(not next(records,None) and set(count)==set(orphan),'持仓分母')
    print('全量持仓核对',i,len(count),flush=True)
    records=compare(db,'holdings_ticker')
    for (d,t),i in orphan.items():
        check(next(records)==(i,1,d,t,d,len(labels[t]),periods[t],count[d,t],len(classes[d,t]),'D'),'持仓汇总')
    check(not next(records,None),'额外汇总')
    return dict(distinct_symbols=len(labels),quarters=len(count),multiple_names=sum(len(s)>1 for s in labels.values()),linked=sum(count.values()))

def metric(db,rows,names,changes,inv):
    unknown=[]
    for i,r in enumerate(rows('metrics'),1):
        t,d=r[:2]
        if t in names: continue
        links={s for (s,old),dates in changes.items() if old==t and any(a>d for a in dates)}
        c=next(iter(links)) if len(links)==1 else None
        unknown.append((i,t,d,len(links),c,r[inv['metrics']['fields'].index('price')],r[inv['metrics']['fields'].index('volume')]))
    candidates={(c,d) for _,_,d,_,c,_,_ in unknown if c is not None}
    matches={}
    for table in ('stocks','funds'):
        for r in rows(table):
            if (r[0],r[1]) in candidates:
                check((r[0],r[1]) not in matches,'重复行情')
                matches[r[0],r[1]]=r[5],r[6]
    idx=compare(db,'metrics')
    out=[]
    for i,t,d,n,c,price,volume in unknown:
        quote=matches.get((c,d),(None,None))
        check(next(idx)==(i,1,t,d,d,n,c,*quote,price,volume,'D'),'统计表复算')
        out.append([t,d,c,price,volume,*quote])
    check(not next(idx,None),'统计余项')
    return out

def run():
    guard(OUT,5<<30)
    cfg=config()
    root=ROLES/'规则.json'
    check(sha(root)=='96c3c454afe8c73c6f5f1d08eecd9bde3f2bf82c4aa01f3c263611068a2feb84' and read(root)==cfg,'上游版本')
    parts={}
    refs={}
    for t in TABLES:
        p=ROLES/t/'诊断.json'
        r=read(p)
        check(r['binding']==sha(root) and r['stats']['digest']==sha(p.parent/(t+'.parquet')),'输出 '+t)
        refs[t]=sha(p)
        for k,x in read(RAW/t/'范围.json')['parts'].items():
            a=r['stats']['parts']['all' if '.ALL.' in k else k.split('year=')[1][:4]]
            check(x['indexed']==a['indexed']==a['not_applicable']+a['unresolved'] and a['unresolved']>0,'分区')
            parts[k]=dict(rows=x['rows'],**a)
    check(len(parts)==60,'分区合计')
    proof=acquisition()['tables']
    inv=read(SNAP)
    def rows(t): return stream(t,inv,proof)
    names={r[2] for r in rows('tickers') if r[0]!='holdings_investor'}
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'输入.json',dict(program=sha(SCRIPT),source=sha(root),reports=refs,
             original={k:proof[k]['sha256'] for k in cfg['files']},eligible=False))
    tests={}
    with connect() as db:
        for group in ('portfolios','actions_index','metrics'):
            file=OUT/(group+'.json')
            if not file.exists():
                if group=='portfolios': result=portfolios(db,rows,names)
                elif group=='actions_index':
                    tags,changes=actions(db,rows,names)
                    result=dict(action=tags,sp500=index_events(db,rows,names))
                else:
                    if 'changes' not in locals():
                        changes=defaultdict(list)
                        for d,a,t,_,_,s,_ in rows('actions'):
                            if a=='tickerchangefrom': changes[t,s].append(d)
                    result=metric(db,rows,names,changes,inv)
                save_new(file,dict(binding=mark,result=result))
            check(read(file)['binding']==mark,'输入变动')
            tests[group]=sha(file)
            print(group,read(file)['result'],flush=True)
    totals={k:sum(v[k] for v in parts.values()) for k in ('rows','indexed','not_applicable','unresolved')}
    doc=dict(binding=mark,tests=tests,parts=parts,totals=totals,eligible=False,classification='PARTIAL',
             reason='占位符判断仅适用于所标字段。所有分区仍有缺证，原引用不改写。')
    print(PROOF,save_new(PROOF,doc),totals,flush=True)

if __name__=='__main__':
    with external_output_lock(M/'主键缺口回放.lock'):
        run()
