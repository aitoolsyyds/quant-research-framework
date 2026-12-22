"""Fault injection in disposable directories on this recovery volume. No scheduler or network."""
from refresh02 import *
from copy import deepcopy
import multiprocessing, signal
import handoff

def try_reader(conn):
    try:
        with locked(MVP,True,False): conn.send('unexpected_exclusive')
    except BlockingIOError:
        conn.send('blocked')
    conn.close()
def test():
    storage()
    results={}
    def confirm(label,value):
        require(value,'failed: '+label)
        require(label not in results,'test collision')
        results[label]='ok'
    def reject(label,fn,why=None,kind=ValueError):
        try: fn()
        except kind as error:
            require(not why or why in str(error),label+' failed for unexpected reason: '+str(error))
            results[label]=str(error)[:140] if isinstance(error,ValueError) else type(error).__name__
        else: raise AssertionError('should reject: '+label)
    def same(path,bytes_):
        return path.is_file() and path.read_bytes()==bytes_
    with locked(MVP,False):
        actual=check_current(DATA,EXPECTED)
        frozen=(DATA/'current.json').read_bytes()
        one,two=multiprocessing.Pipe(duplex=False)
        child=multiprocessing.get_context('fork').Process(target=try_reader,args=(two,))
        child.start()
        child.join(8)
        confirm('independent_process_cannot_publish_during_read',child.exitcode==0 and one.poll() and one.recv()=='blocked')
        one.close()
        two.close()
    source,body,summary=build()
    asof=datetime(2020,12,1,14,30,0,tzinfo=timezone.utc)
    states=check_business(actual,body,asof)
    confirm('expires_at_exact_boundary',all(v['expired_plan'] and not v['allowed'] for v in states.values()))
    confirm('unreleased_before_expiry',all(not v['expired_plan'] and not v['allowed'] for v in check_business(actual,body,asof-timedelta(seconds=1)).values()))
    confirm('dst_and_half_day',summary['long']['cutoff'].endswith('16:00:01-04:00') and summary['long']['action'].endswith('09:30:00-05:00') and summary['short']['cutoff'].endswith('13:00:01-05:00'))
    confirm('original_matches',compare(actual,body,source,body,summary))
    reject('naive_time',lambda:check_business(actual,body,asof.replace(tzinfo=None)),'timezone')
    for label,field,value,why in [('claimed_signal','signal_available_at',summary['long']['cutoff'],'signal'),
                    ('crosses_2021','expires','2021-01-04T09:30:00-05:00','time'),
                    ('future_endpoint','input_sessions',summary['long']['input_sessions'][:-1]+['2020-11-02'],'window'),
                    ('date_gap','input_sessions',summary['long']['input_sessions'][1:],'window')]:
        alt=deepcopy(actual)
        alt['lines']['long'][field]=value
        reject(label,lambda:check_business(alt,body,asof),why)
    other=deepcopy(actual)
    other['permissions']['rank']=True
    reject('scope_escalation',lambda:check_business(other,body,asof),'permissions')
    for lane in ['long','short']:
        file=lane+'.json'
        for action,why in [('duplicate','identity'),('missing','denominator'),('swapped_ids','per-key mismatch'),('wrong_eligibility','identity')]:
            changed=json.loads(body[file])
            keys=changed['keys']
            if action=='duplicate': keys.append(keys[0])
            if action=='missing': keys.pop()
            if action=='swapped_ids':
                first=keys[0]
                second=next(x for x in keys if x['reason']!=first['reason'])
                first['id_sha256'],second['id_sha256']=second['id_sha256'],first['id_sha256']
            if action=='wrong_eligibility': keys[0]['eligible']=True
            variant=dict(body)
            variant[file]=encode(changed)
            changed_manifest=deepcopy(actual)
            changed_manifest['files'][file]=sha(variant[file])
            def process():
                check_business(changed_manifest,variant,asof)
                compare(changed_manifest,variant,source,body,summary)
            reject(lane+'_'+action,process,why)
    # Keep a temporary fixture independent of all referenced, immutable files.
    tmp=check_path(DATA/'isolated',DATA)
    tmp.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='run-',dir=tmp) as temp:
        base=Path(temp)
        probe=base/'input'
        put(probe,b'test-only-v1')
        copy_src=Sources()
        copy_src.pin(probe,sha(b'test-only-v1'))
        payload={'fixture.json':encode({'isolated':True,'version':1})}
        def submit(key,hook=None):
            return publish(base,copy_src,{'fixture.json':encode({'isolated':True,'version':key})},{'isolated_test':True},hook)
        a,result=submit(1)
        current=base/'current.json'
        raw=current.read_bytes()
        confirm('isolated_first_trigger',result=='published' and a['sha256']==digest(base/a['manifest']))
        confirm('isolated_duplicate_trigger',submit(1)==(a,'reused') and same(current,raw))
        original=base/a['manifest']
        original_bytes=original.read_bytes()
        data=original.parent/'fixture.json'
        content=data.read_bytes()
        probe.unlink()
        reject('missing_source',lambda:submit(1),'input key')
        confirm('retain_old_on_missing',same(current,raw))
        put(probe,b'test-only-v1')
        data.unlink()
        reject('missing_payload',lambda:check_current(base),kind=FileNotFoundError)
        put(data,b'corrupt')
        reject('corrupt_payload',lambda:check_current(base),'payload mismatch')
        put(data,content,True)
        reject('unpinned_change',lambda:check_current(base,'0'*64),'unpublished')
        put(current,encode(dict(a,status='withdrawn')),True)
        reject('withdrawal',lambda:check_current(base),'withdrawn')
        reject('no_implicit_reactivation',lambda:submit(1),'withdrawn')
        put(current,raw,True)
        put(current,encode(dict(a,manifest='../outside/manifest.json')),True)
        reject('refuse_escaped_path',lambda:check_current(base),'manifest path')
        put(current,raw,True)
        for point in ['staged','before_commit']:
            def abort(phase):
                if phase==point:raise InterruptedError('injected')
            reject('interrupted_'+point,lambda:submit(2,abort),kind=InterruptedError)
            confirm('current_unchanged_'+point,same(current,raw) and check_current(base,a['sha256'])['batch_id']==a['batch_id'])
            confirm('stage_clean_'+point,not list((base/'releases').glob('*.part')))
        def drift(phase):
            if phase=='before_commit':put(probe,b'revoked',True)
        reject('changed_after_staging',lambda:submit(2,drift),'source changed')
        confirm('no_commit_after_drift',same(current,raw))
        reject('old_not_fresh_after_drift',lambda:check_current(base),'source changed')
        put(probe,b'test-only-v1',True)
        b,result=submit(2)
        confirm('retry_uses_staged_version',result=='published' and b!=a and check_current(base,b['sha256'])['supersedes']==a)
        confirm('duplicate_after_restart',submit(2)==(b,'reused') and same(original,original_bytes) and same(data,content))
        # Kill an isolated child after immutable directory fsync but before pointer switch.
        def abrupt(phase):
            if phase=='before_commit':os._exit(73)
        child=multiprocessing.get_context('fork').Process(target=submit,args=(3,abrupt))
        child.start()
        child.join(12)
        confirm('process_crash',child.exitcode==73 and same(current,encode(b)))
        c,result=submit(3)
        confirm('process_recovery',result=='published' and c!=b and check_current(base,c['sha256'])['supersedes']==b and len(list((base/'releases').glob('dev02-*')))==3)
        confirm('process_retry_idempotent',submit(3)==(c,'reused'))
        device=handoff.DEVICE
        try:
            handoff.DEVICE=['test-wrong-volume','readonly']
            reject('unavailable_volume',lambda:submit(4),'wrong volume')
        finally:handoff.DEVICE=device
        confirm('remount_same_result',submit(3)==(c,'reused') and same(current,encode(c)))
    with locked(MVP,False):
        confirm('no_production_effect',same(DATA/'current.json',frozen) and check_current(DATA,EXPECTED)==actual)
    record=dict(schema='02-isolated/1',scope='historical diagnostic + temporary fixtures',batch_id=actual['batch_id'],
        methods=['real data rebuild','isolated input fault injection','single process test trigger','separate process crash'],
        sha256=EXPECTED,development=True,recommendations=False,scheduled=False,external_calls=False,results=results,
        programs={k:digest(DATA/k) for k in ['prepare.py','handoff.py','exercise.py','refresh02.py','verify_01.py']})
    print(len(results),save_evidence('tests',record))
if __name__=='__main__': test()
