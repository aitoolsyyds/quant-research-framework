"""Reconcile two independently evaluated adjacent boards. No account or current use."""
from collections import Counter
import clocks,rules

def require(ok):
    if not ok:raise ValueError('跨期候选依据不一致')

def previous_day(line,day,cal):
    days=list(cal) if line=='short' else list({d[:7]:d for d in cal}.values())
    i=days.index(day)
    require(i>0)
    return days[i-1]

def compare(rule,prior,old,packet,new,at):
    """Caller must first verify both input releases. Only prior selected IDs are followed."""
    line=prior['line']
    cal=clocks.schedule()
    require(line==packet['line'] and rule in rules.BOARDS[line] and old['configuration']['rule']==rule)
    require(prior['observed']==previous_day(line,packet['observed'],cal))
    require(old['current'] is False and new['current'] is False)
    require(old['pool']==old['scored']==len(prior['ids']) and old['version'])
    cap=old['configuration']['top_k']
    rows=old['rows']
    require(len(rows)==min(cap,old['pool']) and len({x['id'] for x in rows})==len(rows))
    source={x['id']:x for x in prior['rows']}
    require(set(source)==set(prior['ids']) and len(source)==old['pool'])
    why='本期'+new['status']+'，不能确认落榜'
    active=False
    if rules.when(at)>=rules.when(packet['expires']):why='本期版本已失效'
    elif rules.when(at)<rules.when(packet['signal']):why='本期信号尚不可用'
    elif new.get('version'):
        require(new['configuration']==old['configuration'] and old['version']!=new['version'])
        require(new['scored']==new['pool']==len(packet['ids']) and len(new['rows'])==min(cap,new['pool']))
        active=True
    current={x['id']:x for x in packet['rows']} if active else {}
    picked={x['id']:x['rank'] for x in new['rows']} if active else {}
    if active:
        require(len(current)==len(packet['ids']) and set(current)==set(packet['ids']))
        require(len(picked)==len(new['rows']) and set(picked.values())==set(range(1,len(picked)+1)))
        require(all(x['evidence']==rules.digest(rules.canon(current[x['id']])) for x in new['rows']))
    result=[]
    for i,prev in enumerate(rows,1):
        sid=prev['id']
        require(prev['rank']==i and prev['ticker']==source[sid]['ticker'] and prev['evidence']==rules.digest(rules.canon(source[sid])))
        item=dict(id=sid,previous_rank=i,previous_ticker=prev['ticker'],rank=None,decision='待核',reason=why)
        if active and sid not in current:
            reused=any(v['ticker']==prev['ticker'] for v in current.values())
            item['reason']='同代码对应不同永久编号，不沿用旧身份' if reused else '本期池缺少原永久编号，不能确认落榜'
        elif active:
            detail=new['hold_evidence'][sid]
            rank=detail['rank']
            require(type(rank) is int and 1<=rank<=new['pool'] and detail['evidence']==rules.digest(rules.canon(current[sid])))
            require(all(detail[k]==packet[k] for k in ('cutoff','signal','expires')))
            decision='续持' if rank<=cap else '退出'
            require(picked.get(sid)==(rank if rank<=cap else None) and new['hold'][sid].startswith(decision))
            item.update(rank=rank,decision=decision,reason=detail['reason'],ticker=current[sid]['ticker'],
                        evidence=detail['evidence'],available_at=detail['available_at'])
        result.append(item)
    ranks=[x['rank'] for x in result if x['rank'] is not None]
    require(len(set(ranks))==len(ranks))
    counts=Counter(v['decision'] for v in result)
    return dict(previous=prior['observed'],observed=packet['observed'],prior_version=old['version'],
                version=new.get('version') if active else None,rule=rule,line=line,as_of=at,
                cutoff=packet['cutoff'],signal=packet['signal'],expires=packet['expires'],
                rows=result,counts={k:counts[k] for k in ('续持','退出','待核')},current=False)

def fixture(rule,packet,result,at,attach):
    """Two synthetic cohorts. Reuse the same ticker on a different ID deliberately."""
    line=packet['line']
    cal=clocks.schedule()
    day=previous_day(line,packet['observed'],cal)
    plan=clocks.window(line,day,cal)
    a,b,offset,_,unit=rules.RULES[rule]
    rows=[]
    for i in range(20):
        sid='样例%02d'%(i+1) if i<19 else '旧样例'
        rows.append(dict(id=sid,ticker=sid if i<19 else '样例22',market='XNAS',type='common',qualified=True,
                         received=plan['cutoff'],public=plan['cutoff'],risk=None,liquidity=None,issues=[],
                         unit=unit,version='fixture1',**{a:100 if offset else 100+(i*7%23),b:100 if offset else 500}))
    prior=dict(line=line,snapshot='fixture1',ids=[x['id'] for x in rows],rows=rows,
               **{k:v for k,v in plan.items() if k!='end'},expires=plan['end'])
    attach(prior,rule)
    receipt=dict(purpose='fixture',enabled=True,sha256=rules.digest(rules.canon(prior)),rule=rule)
    old=rules.rank(prior,rule,receipt,plan['signal'])
    return compare(rule,prior,old,packet,result,at)
