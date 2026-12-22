"""One-shot injected clock, 2015–2020 fixture only. No resident worker or real data service."""
from datetime import timedelta,timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
import sqlite3,hashlib,json,os,fcntl
import clocks,journal

class RateLimited(Exception):
    """A fixture receiver may report a shared source cooldown."""
    def __init__(self,after=None):
        self.after=after

def deadline(t,attempt,after=None):
    now=t.astimezone(timezone.utc)
    retry=now+timedelta(seconds=min(900,30*2**min(5,attempt-1)))
    try:
        text=str(after).strip()
        if text.isascii() and text.isdecimal():
            requested=now+timedelta(seconds=min(int(text[:12]),315360000) if len(text)<=12 else 315360000)
        else:
            requested=parsedate_to_datetime(text)
            if requested.tzinfo is None:raise ValueError()
        retry=max(retry,requested)
    except (ValueError,OverflowError,TypeError,IndexError):
        pass
    return retry.astimezone(clocks.NY).isoformat()

def slots(start,now):
    cal=clocks.schedule()
    days=list(cal)
    if start>now or start.year<2015 or now.year>2020:
        raise ValueError('仅限开发段的隔离时钟')
    monthends=set({d[:7]:d for d in days}.values())
    for i,d in enumerate(days[:-3]):
        if cal[d][0]>now:break
        for line in ('short','long'):
            if line=='long' and d not in monthends:continue
            ix=i+(line=='short')
            due=cal[days[ix]][1]+timedelta(seconds=1)
            if not start<=due<=now:continue
            try:w=clocks.window(line,d,cal)
            except ValueError:continue
            if w['first']:
                yield line,d,w

def tick(folder,start,now,*,powered,online,enabled,allowed,limit,receive,recheck=None):
    """Reconcile due slots with a local test receiver. Never enables an actual schedule."""
    if not powered:return []
    journal.check()
    root=Path(folder)
    if root.resolve()!=root or root.parent!=journal.HERE or not root.name.startswith('clock-test-'):
        raise ValueError('隔离工作区不符')
    if limit is None:limit=0
    if any(type(b)!=bool for b in (powered,online,enabled)) or type(limit)!=int or limit<0:raise ValueError('invalid inputs')
    lower=clocks.local(start)
    t=clocks.local(now)
    due=sorted(slots(lower,t),key=lambda x:x[2]['signal'])
    path=root/'simulation.sqlite3'
    if path.is_symlink():raise ValueError('link')
    # Serialize the whole tick even across durable pre-call commits.
    lock=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        fcntl.flock(lock,fcntl.LOCK_EX)
        return reconcile(path,start,now,due,t,online,enabled,allowed,limit,receive,recheck)
    finally:os.close(lock)

def reconcile(path,start,now,due,t,online,enabled,allowed,limit,receive,recheck):
    conn=sqlite3.connect(path,timeout=10)
    try:
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('create table if not exists state(k text primary key,v text not null)')
        conn.execute('create table if not exists log(k text,stamp text,status text,attempt int)')
        def get(k):
            a=conn.execute('select v from state where k=?',(k,)).fetchone()
            return json.loads(a[0]) if a else None
        def put(k,v):
            conn.execute('insert or replace into state values(?,?)',(k,json.dumps(v,sort_keys=True)))
        def log(k,rec,state):
            rec.update(status=state,visible=state=='verified',current=False)
            put(k,rec)
            conn.execute('insert into log values(?,?,?,?)',(k,now,state,rec['attempt']))
        control=get('control')
        if control and (control['start']!=start or clocks.local(control['time'])>t or control['calendar']!=clocks.PIN):
            raise ValueError('时钟倒退或基线变化')
        put('control',dict(time=now,start=start,calendar=clocks.PIN))
        shared=get("source_retry")
        reports=[]
        for line,day,w in due:
            k=line+'|'+day
            before=get(k)
            rec=dict(before) if before else dict(line=line,day=day,attempt=0,release=None,retry=None)
            token=hashlib.sha256((clocks.PIN+k+w['signal']).encode()).hexdigest()
            rec.update(signal=w['signal'],expiry=w['end'],current=False)
            state=None
            if t>=clocks.local(w['end']):state='expired'
            elif not enabled:state='stopped'
            elif not online:state='offline'
            elif allowed.get(line) is not True:state='revoked'
            elif t>=clocks.local(w['action']):state='missed_action'
            elif rec.get('pending') or rec.get('release'):
                # An unacknowledged call survives process death and control changes.
                # Local lookup only. Silence is not confirmation of non-delivery.
                original=rec.get('pending') or rec.get('release')
                if original!=token:raise ValueError('task identity mismatch')
                try:answer=recheck(line,day,token) if recheck else None
                except (OSError,ValueError,KeyError):answer=None
                if answer is True:
                    rec.update(release=token,retry=None,pending=None)
                    state='verified'
                elif answer=='absent' and rec.get('pending'):
                    rec['pending']=None
                elif not rec.get('pending') and (answer is False or answer=='absent'):
                    state='source_changed'
                    rec.update(pending=None,release=None)
                else:state='unresolved'
            if state is None and shared and t<clocks.local(shared):state='source_backoff'
            if state is None and rec['retry'] and t<clocks.local(rec['retry']):state='backoff'
            if state is None and not limit:state='quota'
            if state is None:
                limit-=1
                rec['attempt']+=1
                rec.update(pending=token,release=None,retry=deadline(t,rec['attempt']))
                log(k,rec,'receiving')
                conn.commit()
                conn.execute('BEGIN IMMEDIATE')
                rec['pending']=None
                try:
                    proof=receive(line,day,token)
                    if proof!={'kind':'fixture','line':line,'day':day,'key':token,'current':False}:
                        raise ValueError('wrong receipt')
                    rec.update(release=token,retry=None)
                    state='verified'
                except RateLimited as issue:
                    shared=deadline(t,rec['attempt'],issue.after)
                    put('source_retry',shared)
                    rec['retry']=shared
                    state='rate_limited'
                except (ValueError,OSError,TimeoutError):
                    rec["pending"]=token
                    rec['retry']=deadline(t,rec['attempt'])
                    state='failed'
            rec['source_retry']=shared if state in ('source_backoff','rate_limited') else None
            rec.update(status=state,visible=state=='verified',current=False)
            if before!=rec:log(k,rec,state)
            reports.append(rec)
        conn.commit()
        return reports
    finally:conn.close()
