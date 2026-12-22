"""02 separate diagnostic purpose. Only aggregate evidence, never scores or issuer lists."""
from pathlib import Path
from hashlib import sha256
import os,stat
import clocks,receipt as r

ENTRY='1b1577975ea3c0a2d2993346ba0d3c94392d591331846b3539a48b6c18f62b15'
PATH='Data/diagnostics/current.json'
def require(x):
    if not x:raise ValueError('diagnostic mismatch')
def signature(s):
    return s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns
def source(path,pin,cache):
    area,name=path.split('/',1)
    root={'project':r.ROOT.parents[2]/'project','results':r.ROOT.parent}[area]
    f=root/name
    require(f.resolve()==f and f.is_relative_to(root))
    st=f.stat()
    require(stat.S_ISREG(st.st_mode) and st.st_dev==r.ROOT.stat().st_dev)
    r.read_guard.mark(f,st)
    expected=signature(st)
    if cache.get(path)!=(expected,pin):
        with f.open('rb') as stream:
            require(signature(os.fstat(stream.fileno()))==expected)
            h=sha256()
            while chunk:=stream.read(4<<20):h.update(chunk)
            require(h.hexdigest()==pin and signature(os.fstat(stream.fileno()))==expected)
        cache[path]=(expected,pin)
    return f,expected

def reconcile(line,data,old,s,prior):
    cal=clocks.schedule()
    obs=data['observation']
    plan=clocks.window(line,obs,cal)
    clock=s['clock']
    require(data['lane']==line and obs==old['observation']==clock['observation'])
    require(clock['signal_available_at'] is None and s['candidate_count'] is None and s['selection']=='blocked')
    require(plan['signal']==clock['cutoff'] and plan['action']==clock['action'] and plan['end']==clock['expires'])
    require(list(clocks.inputs(dict(line=line,**plan),cal))==clock['input_sessions'])
    require(s['id_set_sha256']==prior['id_set_sha256'])
    rows=data['keys']
    require(len(rows)==len(old['keys'])==len({x['id_sha256'] for x in rows}))
    for x,y in zip(rows,old['keys'],strict=True):
        require(all(x[k]==v for k,v in y.items()) and x['eligible'] is False)
    pool=[x for x in rows if x['scope']=='observation']
    n=len(pool)
    require(n==s['counts']['observed'] and len(rows)-n==s['counts']['outside']==1)
    for x in pool:
        a=x['risk']
        p=x['prices']
        require(a['available'] is False and not x['identity']['verified_for_ranking'] and not p['current_or_historical_signal_authorized'])
        require(p['window_expected']==len(clock['input_sessions']))
        require(a['cutoff_after_lock']==(clocks.local(a['source_cutoff'])>clocks.local(clock['cutoff'])))
    risk={k:sum(x['risk'][k] for x in pool) for k in ('present','numeric','available','cutoff_after_lock')}
    require(all(s['risk'][k]==v for k,v in risk.items()))
    counts=dict(required_bars=sum(x['prices']['window_expected'] for x in pool),
        valid_required_ohlcv=sum(x['prices']['valid_adjusted_ohlcv'] for x in pool),
        missing_bars=sum(x['prices']['missing_bars'] for x in pool),
        old_screen_zero_volume_keys=sum(x['input_screen'] and x['prices']['zero_volume']>0 for x in pool),
        original_common_zero_volume_keys=sum(x['old_common_pool'] and x['prices']['zero_volume']>0 for x in pool),
        revised_after_lock=sum(x['prices']['later_update']>0 for x in pool))
    require(all(s['prices'][k]==v for k,v in counts.items()))
    identity=dict(known_time=sum(x['identity']['known_time'] for x in pool),
                  last_venue=sum(x['identity']['exchange_evidence']=='LAST_VENUE_ONLY' for x in pool))
    require(identity['known_time']==s['identity']['known_time']==0 and
            identity['last_venue']==s['identity']['exchange_evidence']['LAST_VENUE_ONLY'])
    screen=sum(x['input_screen'] for x in pool)
    complete=sum(x['input_screen'] and x['prices']['valid_adjusted_ohlcv']==x['prices']['window_expected'] for x in pool)
    exact=sum(x['prices']['formula_fields_match'] for x in pool)
    zeros=sum(x['prices']['zero_volume'] for x in pool if x['input_screen'])
    require(screen==s['counts']['single'] and complete==screen-s['prices']['old_screen_incomplete_ohlcv'])
    require(exact==s['prices']['exact_rule_fields'] and zeros==s['prices']['old_screen_zero_volume_bars'])
    require(sum(x['old_common_pool'] for x in pool)==s['counts']['common'])
    return dict(observed=n,identity=identity,screen=screen,complete=complete,exact=exact,zero_bars=zeros,date=obs,prices=counts,risk=risk,old_common=sum(x['old_common_pool'] for x in pool),
                clock=clock['cutoff'],candidate_count=None)

def read(primary,cache):
    if primary.get('state')!='diagnostic':return dict(state='primary_unavailable')
    try:
        rights=r.raw_file(r.ROOT,'Data/entitlement-personal.json')
        require(r.sha(rights)=='031bbfac13e98bf003001f1f3815a094bdc5d5a42dd10223352ee2080fa32525')
        scope=r.parse(rights)['granted_scope']
        require(scope['subscriber_only'] and scope['local_only'] and not any(scope[k] for k in
                ('current_candidate_permission','historical_signal_permission','automatic_refresh','export')))
        raw=r.raw_file(r.ROOT,PATH)
        if r.sha(raw)!=ENTRY:return dict(state='unreviewed')
        p=r.parse(raw)
        folder='Data/diagnostics/'+p['manifest'].rsplit('/',1)[0]+'/'
        def get(name,pin):
            b=r.raw_file(r.ROOT,folder+name,16<<20)
            require(r.sha(b)==pin)
            return r.parse(b)
        m=get('manifest.json',p['sha256'])
        require(m['batch_id']==p['batch_id'] and not any(m['permissions'].values()) and m['signal_available_at'] is None)
        require(m['allowed_uses']==['historical_clock','coverage_diagnostics'])
        summary=m['summary']
        require(summary['primary']['sha256']==primary['sha256'] and summary['primary']['batch_id']==primary['batch_id'])
        require(r.sha(r.raw_file(r.ROOT,'Framework/rules-v3.md'))==summary['rule_snapshot'])
        checks=[source(k,v,cache) for k,v in m['sources'].items()]
        files={name:get(name,pin) for name,pin in m['files'].items()}
        require(files['coverage.json']==summary)
        lines={}
        for line in ('long','short'):
            old=r.parse(r.raw_file(r.ROOT,'Data/releases/'+primary['batch_id']+'/'+line+'.json'))
            lines[line]=reconcile(line,files[line+'.json'],old,summary['lines'][line],primary['lines'][line])
        require(all(signature(f.stat())==sig for f,sig in checks))
        require(r.raw_file(r.ROOT,PATH)==raw and r.sha(r.raw_file(r.ROOT,'Data/current.json'))==primary['entry_sha256'])
        require(r.raw_file(r.ROOT,'Data/entitlement-personal.json')==rights)
        return dict(state='coverage',rights=r.sha(rights),entry=ENTRY,batch_id=m['batch_id'],sha256=p['sha256'],sources=len(checks),
                    scope=m['allowed_uses'],rank=False,current=False,lines=lines)
    except (OSError,TypeError,ValueError,KeyError,IndexError,AttributeError,ArithmeticError) as exc:
        return dict(state='unavailable',reason=type(exc).__name__)
