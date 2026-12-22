"""Delta rule for accepted, immutable C research frames only. Never emits live watch data."""
from fractions import Fraction as F
from datetime import datetime, timezone

from center import check
from trial_v32 import evaluate, rank, clock
from increment_trial_v32 import advance

KEYS='symbol security_id vendor_exchange vendor_delisted vendor_first_price_date vendor_category directory_name'.split()


def stamp(meta):
    days=meta['signal_days']
    limit=clock(meta['clock'])
    check(not meta['outcomes_read'] and days and days==sorted(set(days)) and days[-1]<=limit.date().isoformat(),'calendar')
    check(meta['received'] and max(map(clock,meta['received'].values()))<=min(limit,datetime.now(timezone.utc)),'late')
    return limit


def guard_frame(line,meta,pool,quotes):
    stamp(meta)
    check(len(meta['signal_days'])==(11 if line=='short' else 12),'window')
    check(len(pool)==len({r['security_id'] for r in pool.values()}) and pool and all(
        t==r['symbol'] and r['decision']=='ELIGIBLE_OBSERVED' and r['security_id'] for t,r in pool.items()),'universe')
    for t in pool:
        check(t in quotes and set(quotes[t])<=set(meta['signal_days']),'foreign date')


def point(bar,day,limit):
    if not bar:return ('missing',)
    px,vol,u,lo,hi,c=bar
    if not u or not day<=u<=limit or not all([px,vol,lo,hi,c]):return ('invalid',)
    try:
        if F(px)<=0 or not 0<F(lo)<=F(c)<=F(hi):return ('invalid',)
        if F(vol)<=0:return ('no_volume',)
        return ('ok',F(px))
    except (ValueError,ZeroDivisionError):
        return ('invalid',)


def apply(line,frame,holds,prior=None):
    meta,pool,quotes,events,reports=frame
    quotes={t:quotes.get(t,{}) for t in pool}
    events={t:events.get(t,set()) for t in pool}
    guard_frame(line,meta,pool,quotes)
    days=meta['signal_days']
    limit=meta['clock'][:10]
    check(not prior or (line,meta['clock'],days)==prior['scope'],'different signal requires window advance')
    points=days if line=='long' else [days[0],days[-1]]
    ids={r['security_id'] for r in pool.values()}
    check(set(holds)<=ids,'unknown hold')
    check(all(set(z)<=set(['price','gp']) for z in holds.values()),'unknown branch')
    old=prior['cache'] if prior else {}
    work={}
    cache={}
    dirty={}
    for t,r in pool.items():
        sid=r['security_id']
        shared=tuple(r[k] for k in KEYS),tuple(sorted(events.get(t,())))
        if sid in old:check(old[sid][0][0]==shared[0],'identity revision requires separate check')
        bars=tuple(point(quotes[t].get(d),d,limit) for d in points)
        fiscal=reports.get(t)
        if fiscal:check(fiscal[4] and fiscal[4]<=limit,'future filing')
        sig=shared,bars,fiscal
        changed=tuple(k for i,k in enumerate(('identity_event','price','fiscal'))
                      if sid not in old or sig[i]!=old[sid][i])
        if changed:dirty[t]=r
        cache[sid]=sig
        work[sid]=changed
    # Cache raw components separately from pool-mask revisions. Never persist stale ancillary fields.
    safe={t:{d:bar for d,bar in quotes[t].items() if d in points and point(bar,d,limit)[0]!='invalid'} for t in dirty}
    evaluated=evaluate(line,meta,dirty,safe,events,reports)
    raw={}
    effective={}
    for t,r in pool.items():
        s=r['security_id']
        if s in evaluated:
            v=evaluated[s]
            raw[s]=(v['price'],v['gp'],tuple(v['pwhy']),tuple(v['gwhy']))
            if any(b[0]=='invalid' for b in cache[s][1]):
                raw[s]=(None,v['gp'],('invalid endpoint',),tuple(v['gwhy']))
        else:raw[s]=prior['raw'][s]
        effective[s]={k:(None if k in holds.get(s,()) else raw[s][j]) for j,k in enumerate(['price','gp'])}
    boards={}
    rebuilt=[]
    for i in ([0,1,2] if line=='long' else [3,4]):
        fields=[['price'],['gp'],['price','gp'],['price'],['price']][i]
        def scores(v):
            return {s:tuple(row[k] for k in fields) for s,row in v.items() if all(row[k] is not None for k in fields)}
        if not prior or scores(effective)!=scores(prior['eligible']):
            order,pct,_=rank(effective,i)
            boards[i]={s:(j,pct[s]) for j,s in enumerate(order,1)}
            rebuilt.append(i)
        else:boards[i]=prior['boards'][i]
    return dict(scope=(line,meta['clock'],days),cache=cache,work=work,raw=raw,eligible=effective,
                boards=boards,rebuilt=rebuilt,dirty=sorted(dirty))


def risk_step(seed,days,quotes,limit,previous=None):
    check(days==sorted(set(days)) and days and seed['through']<days[0],'risk calendar')
    anchor=(seed['through'],tuple(seed['base']))
    if previous:check(previous['anchor']==anchor and list(previous['states'])==days,'risk origin')
    state=anchor[1]
    states={}
    bars={}
    start=None
    for d in days:
        row=quotes.get(d)
        # A positive-volume revision does not alter a Wilder range. Validate before reuse.
        if point(row,d,limit)[0]!='ok':return None
        bars[d]=tuple(F(row[j]) for j in (0,3,4))
        if previous and start is None and previous['bars'].get(d)==bars[d]:
            state=previous['states'][d]
        else:
            start=start or d
            state=advance(*state,row,d,limit)
        states[d]=state
    return dict(anchor=anchor,bars=bars,states=states,first=start,value=100*state[0]/state[1])
