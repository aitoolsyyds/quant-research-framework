"""Manual, local receipt for a predeclared pair. No raw data in outputs."""
import receipt as r, coverage02,clocks,formula,json
from pathlib import Path
ENTRY='cd3fc8fd378a5fd7d508b941d258f4381b14dfb506d64706e3363cbe188d7f1e'
PATH='Data/personal/current.json'
HERE=Path(__file__).resolve().parent
def ensure(ok,label):
    if not ok:raise ValueError(label)
def envelope(cache):
    ptr=r.raw_file(r.ROOT,PATH)
    ensure(r.sha(ptr)==ENTRY,'entry')
    p=r.parse(ptr)
    folder='Data/personal/'+p['manifest'].rsplit('/',1)[0]+'/'
    def read(name,pin):
        raw=r.raw_file(r.ROOT,folder+name)
        ensure(r.sha(raw)==pin,'payload')
        return raw
    m=r.parse(read('manifest.json',p['sha256']))
    ensure(m['purpose']=='personal' and p['batch_id']==m['batch_id'] and not any(m['permissions'].values())
           and m['allowed_uses']==['personal_archive_arithmetic','historical_data_quality'],'scope')
    refs={k:coverage02.source(k,v,cache) for k,v in m['sources'].items()}
    ensure(len(refs)==43,'sources')
    payload={k:read(k,v) for k,v in m['files'].items()}
    a=r.parse(payload['checks.json'])
    records=a.pop('records')
    ensure(a==m['summary'] and not a['live'] and not a['rank'] and a['not_a_list'] and a['quality']=='C','summary')
    plan=r.raw_file(r.ROOT,'Data/personal-scope.json')
    ensure(r.sha(plan)==a['plan'] and r.parse(plan)['sources']==a['inputs'],'plan')
    rights=r.raw_file(r.ROOT,'Data/entitlement-personal.json')
    ensure(r.sha(rights)==a['inputs']['personal']==a['rights']['receipt'],'rights')
    ensure(a['rights']['active_at_confirmation'] and not any(a['rights'][k] for k in ('cloud','export','renewal_assumed')),'rights')
    return p,m,records,refs,r.parse(plan)
def recheck(refs):
    ensure(all(coverage02.signature(f.stat())==sig for f,sig in refs.values()),'source changed')
    ensure(r.sha(r.raw_file(r.ROOT,PATH))==ENTRY,'entry changed')
def digest_rows(rows):
    return r.sha((json.dumps(rows,ensure_ascii=False,allow_nan=False,sort_keys=True,separators=(',',':'))+'\n').encode())
def versions():
    return {k:r.sha(r.raw_file(HERE,k)) for k in ('audit_personal.py','clocks.py','formula.py')}
PROOF='a68dff00153e9dbb7d80a4747efd427c2981a7e07e85659881c59febc55b0a92'
def read(coverage,sec,cache):
    if coverage.get('state')=='manual_only':return dict(state='manual_only'),[]
    if coverage.get('state')!='coverage' or sec.get('state')!='fields_only':return dict(state='parent_unavailable'),[]
    try:
        p,m,rows,refs,plan=envelope(cache)
        ensure(plan['sources']==dict(diagnostics=coverage['sha256'],personal=coverage['rights'],sec=sec['sha256']),'cross-reference')
        raw=r.raw_file(HERE,'audit-'+p['batch_id']+'-'+PROOF[:12]+'.json')
        ensure(r.sha(raw)==PROOF,'audit pin')
        proof=r.parse(raw)
        ensure(proof['entry']==ENTRY and proof['sha256']==p['sha256'] and proof['payload']==m['files']['checks.json']
               and proof['program']==versions() and not proof['rank'] and not proof['current'],'audit binding')
        details=[]
        for row in rows:
            windows=[]
            for name in ('long','short'):
                rec=row['lines'][name]
                windows.append(dict(line=name,observation=rec['observation'],first=rec['input_sessions'][0],
                    last=rec['input_sessions'][-1],basis=rec['basis'],count=len(rec['input_sessions']),
                    ratio=rec['snapshot_ratio'],planned_lock=rec['planned_lock'],revised=rec['updates_after_lock']))
            details.append(dict(symbol=row['symbol'],filing=row['sec_reference'],windows=windows))
        recheck(refs)
        return dict(state='reconciled',audit=PROOF,scope=m['allowed_uses'],rights=coverage['rights'],
                    **{k:proof[k] for k in ('batch_id','entry','sha256','checks','points','sources','rank','current','positions','payload')}),details
    except (OSError,ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError):
        return dict(state='unavailable'),[]
