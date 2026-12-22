"""Isolated fault injection against copies. Nothing in the real release tree or receiver is modified."""
from issuer_v1.integrity import *
import leaf02
from copy import deepcopy
from unittest.mock import patch
import sys
def run():
    personal_checks()
    statuses={}
    src=Sources()
    src.code('issuer_v1/checks.py')
    src.code('issuer_v1/integrity.py')
    src.code('leaf02.py')
    def ok(label,truth):
        require(truth and label not in statuses,'test failure: '+label)
        statuses[label]='ok'
    def reject(label,fn,exc=ValueError):
        try:fn()
        except exc:ok(label,True)
        else:raise AssertionError(label)
    with locked(MVP,False):
        active={role:(DATA/role/'current.json').read_bytes() for role in EXT}
        def originals(role):
            ptr=json.loads(active[role])
            path=DATA/role/ptr['manifest']
            m=checked(role,EXT[role],False)
            src.pin(path,EXT[role])
            return m,{k:src.pin(path.with_name(k),h).read_bytes() for k,h in m['files'].items()}
        fm,ff=originals(PUBLIC)
        pm,pf=originals(MATCH)
        am,af=originals(KIND)
        records=json.loads(ff['filings.json'])['records']
        events=json.loads(ff['actions.json'])['records']
        vendor=json.loads(pf['checks.json'])
        exception=json.loads(af['checks.json'])
        official=src.read(F/'01-issuer-receipt-f4dc2c8ed4c31d46.json',REQ)
        sub=src.read(DATA/COUNTERS[MATCH][0],COUNTERS[MATCH][1])
        prior=src.read(BASE/'flag-corroboration.json',RAW)
        web=src.read(BASE/'supplemental-fields.json',FIELDS)
        account=src.read(DATA/'entitlement-personal.json',RIGHTS)
        scope=src.read(DATA/'personal-scope.json',PLAN)
    for k in ('status','withdrawn_at','signal_available_at','permissions'):
        fake=deepcopy(fm)
        fake[k]='withdrawn' if k=='status' else {'rank':True} if k=='permissions' else utc()
        reject('deny_change_'+k,lambda:restrictions(fake))
    for k in ('first_local_at','first_public_at','eligible','period_end','cik','context','security_title','filing_date_conflict'):
        faulty=deepcopy(records)
        faulty[0][k]=faulty[0]['accepted_ny'] if 'first_' in k else True if k in ('eligible','filing_date_conflict') else faulty[1][k]
        reject('filing_'+k,lambda:bind_lines(official,faulty,events))
    for case in ('record_as_ex','payable_as_ex','effective_as_trade','share_unit','payment_assumed','owner_swap'):
        faulty=deepcopy(events)
        if case=='record_as_ex':faulty[0]['issuer_ex_date']=faulty[0]['record']
        if case=='payable_as_ex':faulty[6]['issuer_ex_date']=faulty[6]['payable']
        if case=='effective_as_trade':
            s=next(e for e in faulty if e['kind']=='split')
            s['first_adjusted_trade']=s['effected']
        if case=='share_unit':faulty[0]['normalized_usd_per_share']=faulty[0]['nominal_usd_per_share']
        if case=='payment_assumed':faulty[0]['execution_confirmed']=True
        if case=='owner_swap':faulty[0]['symbol'],faulty[-1]['symbol']=faulty[-1]['symbol'],faulty[0]['symbol']
        reject(case,lambda:bind_lines(official,records,faulty))
    for part in ('daily_basis','actions','lanes','identity'):
        a=deepcopy(vendor)
        x,y=a['records']
        x[part],y[part]=y[part],x[part]
        reject('same_counts_change_'+part,lambda:attribution(a,sub))
    for part in ('halt_or_no_trade','correction','tradeability','actual_unadjusted_volume','eligible_for_scoring','exchange_first_received_at','qualified_for_use','finra_status','additional_source'):
        a=deepcopy(exception)
        item=next(q for q in a['cells'] if q['flag']=='zero')
        item[part]=True if part!='finra_status' else 'positive_off_exchange'
        reject('change_flag_'+part,lambda:audit_flags(a,prior,web))
    a=deepcopy(exception)
    a['cells'][0],a['cells'][2]=a['cells'][2],a['cells'][0]
    reject('equal_totals_reassigned_flag',lambda:audit_flags(a,prior,web))
    for key in ('active_as_confirmed','automatic_refresh','model_upload','historical_signal_permission','current_candidate_permission','subscriber_only','local_only'):
        mutant=deepcopy(account)
        area=mutant['confirmation' if key=='active_as_confirmed' else 'granted_scope']
        area[key]=not area[key]
        reject('license_'+key,lambda:permit(scope,mutant))
    body=src.pin(DIR/'CNMSshvol20191129.txt','2225039970474581211d96562bc3082a762f044c01261c637c57278f496df234').read_bytes()
    reject('truncated_report',lambda:validate_file(body[:-6],'20191129'))
    reject('report_date_replaced',lambda:validate_file(body,'20191231'))
    first=body.splitlines()[1]
    reject('report_duplicate',lambda:validate_file(body.replace(body.splitlines()[2],first,1),'20191129'))
    timecheck=example(src)
    ok('printed_split_volume_counterexample',timecheck['actual_tape_shares'] is None and Fraction(timecheck['difference_shares'])>187)
    bind_lines(official,records,events)
    attribution(vendor,sub)
    audit_flags(exception,prior,web)
    ok('restored_content',True)
    shared=DATA/'isolated'
    check_path(shared,DATA)
    with tempfile.TemporaryDirectory(dir=shared,prefix='.issuer-check-') as tmp:
        root=Path(tmp)
        local=root/'test-only'
        def base(role):
            require(role==PUBLIC and root.is_relative_to(shared),'isolated path')
            return local
        with patch.object(leaf02,'area',base),patch.object(leaf02,'MVP',root):
            # Only use temporary copies of the already approved public fields.
            def preview(extra):
                return leaf02.release(PUBLIC,Sources(),ff,dict(fm['summary'],fault_injection_revision=extra),previous=first_ptr['sha256'] if extra else None)
            first_ptr,mode=preview(0)
            ok('first_commit',mode=='published' and checked(PUBLIC,first_ptr['sha256'])['batch_id']==first_ptr['batch_id'])
            ok('repeat_no_change',preview(0)==(first_ptr,'reused'))
            old=(local/'current.json').read_bytes()
            def break_before_commit(dest,data,*args,**kwargs):
                if dest.name=='current.json':raise InterruptedError('isolated precommit fault')
                return put(dest,data,*args,**kwargs)
            with patch.object(leaf02,'put',break_before_commit):
                reject('interruption_before_pointer',lambda:preview(1),InterruptedError)
            ok('no_half_publication',(local/'current.json').read_bytes()==old and checked(PUBLIC,first_ptr['sha256'])['batch_id']==first_ptr['batch_id'])
            current,mode=preview(1)
            ok('resume_pending_commit',mode=='published' and checked(PUBLIC,current['sha256'])['supersedes']==first_ptr)
            ok('corrected_idempotent',preview(1)==(current,'reused'))
            reject('stale_reader',lambda:checked(PUBLIC,first_ptr['sha256']))
            ptr=local/'current.json'
            saved=ptr.read_bytes()
            put(ptr,encode(dict(current,status='withdrawn')),True)
            reject('withdrawal',lambda:checked(PUBLIC,current['sha256']))
            put(ptr,saved,True)
            member=(local/current['manifest']).with_name('actions.json')
            previous=member.read_bytes()
            put(member,previous+b' ',True)
            reject('changed_payload',lambda:checked(PUBLIC,current['sha256']))
            put(member,previous,True)
            saved_member=member.with_suffix('.away')
            member.rename(saved_member)
            reject('missing_payload',lambda:checked(PUBLIC,current['sha256']))
            saved_member.rename(member)
            ok('exact_restore',checked(PUBLIC,current['sha256'])['batch_id']==current['batch_id'])
    ok('isolated_directory_removed',not root.exists())
    with locked(MVP,False):
        for name,pin in EXT.items():
            ok('unmodified_'+name,active[name]==(DATA/name/'current.json').read_bytes() and checked(name,pin,False)['status']=='diagnostic_only')
    verify_sources(src.pins)
    return dict(schema='02-issuer-tests/1',real_pointers_changed=False,scope='local disposable copy and in-memory counterexamples',
        automatically_scheduled=False,signal=False,inputs=src.pins,tests=statuses,manifests=EXT)
if __name__=='__main__':
    value=run()
    if sys.argv[1:]==['--record']:
        target=BASE/'isolated-checks.json'
        with locked(BASE,True):
            if not target.exists():put(target,encode(value))
            require(target.read_bytes()==encode(value),'earlier test version')
    else:require(not sys.argv[1:],'unknown option')
    print('isolated',len(value['tests']),sha(encode(value)))
