"""Validate queue completion and release without granting numerical acceptance."""
from datetime import datetime
import json
from pathlib import Path
import sys

from dependency_audit import FISCAL,HERE,TECH
sys.path.insert(0,str(HERE.parent/'wave17'))
from pair_parent import REAL_LOCK,checked,need,observed_openers,pin,read

ISSUER = 'REF_REDACTED'
TS = 'tech265.03.2010.SHARADAR:192707'
FS = 'fiscal162.201804.201805'
TED = TECH/'independent_receipt/RESULT.json'
TRUN = TECH/'2010_03_192707'
FRUN = FISCAL/'run-001'
FORDER = FISCAL/'CONTROLLER_ORDER.json'
FSTAGE = FISCAL/'STAGING.json'


def timestamp(x):
    return datetime.fromisoformat(x)


def wait(path, phase=None):
    e = read(path)
    need(e['source']=='OWN_SUBPROCESS_WAIT' and e.get('native_exit',e.get('exit_code'))==0 and e.get('reason') is None
         and (phase is None or e.get('phase',phase)==phase),'PREDECESSOR_NATIVE_WAIT '+str(path))
    return e


def release(lock, origin, parent, witness, openers):
    exact = (str(REAL_LOCK),lock['device'],lock['inode'])
    need((witness['path'],witness['device'],witness['inode'])==exact and
         (origin['path'],origin['device'],origin['inode'])==exact and
         parent['source']=='OWN_SUBPROCESS_WAIT' and parent['exit_code']==0 and parent['pid']==origin['pid']
         and parent['identity']==origin['identity'],'PREDECESSOR_PARENT_OR_SHARED_LOCK_IDENTITY')
    need(witness['method']=='EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE' and witness['acquired'] is True
         and witness['closed'] is True and witness['pid']!=origin['pid'] and not witness['observed_other_openers_after_close']
         and timestamp(witness['closed_at'])>=timestamp(witness['acquired_at'])>=timestamp(parent['exited_at']),
         'POSITIVE_RELEASE_AFTER_WAIT_REQUIRED')
    need(origin['pid'] not in openers,'ORIGINAL_PREDECESSOR_STILL_OWNS_LEASE')


def active_fiscal_order():
    order = read(FORDER)
    a = read(FRUN/'admission.json')
    need(order['scope']==FS and order['issuer_chat']==ISSUER and order['status']=='RELEASED_FOR_THIS_SCOPE'
         and order['staging']==a['staged']==pin(FSTAGE)
         and a['predecessors']['controller_order_receipt']==pin(FORDER)
         and a['predecessors']['technical_completion']==order['technical_completion']
         and (a['lock_device'],a['lock_inode'])==(order['shared_lock']['device'],order['shared_lock']['inode']),
         'ORIGINAL_FISCAL_ORDER_AND_STAGE')
    return order,a


def actual_technical(lock,identify,openers):
    order,a = active_fiscal_order()
    queue = order['technical_completion']
    source = checked(queue['native_trace'])
    need(source==TECH/'TRIALS.jsonl' and queue['task']==TS and queue['same_lock_released'] is True,
         'ORIGINAL_TECHNICAL_HANDOFF_TRACE')
    rows = [json.loads(line) for line in source.read_bytes().splitlines()]
    owner, = [r for r in rows if r['event']=='LOCK_ACQUIRED']
    tech_slot = read(checked(owner['slot']))
    need(owner['pid']==queue['previous_lock_owner'] and owner['slot']==pin(TECH/'COORDINATOR_SLOT.json')
         and tech_slot['issuer_chat']==ISSUER and tech_slot['task']==TS
         and rows[-1]['event']=='LEAVING_LOCK_CONTEXT' and any(r['event']=='ALL_READ_BACK' for r in rows)
         and not any(r['event']=='ERROR' for r in rows),'TECHNICAL_ORIGINAL_ORDER_OR_JOURNAL')
    end_path, probe_path = TECH/'MODERATOR_PARENT_WAIT.json', TECH/'MODERATOR_LOCK_RELEASE_PROBE.json'
    parent,probe = wait(end_path),read(probe_path)
    need(parent['journal']==queue['native_trace'] and probe['native_parent_wait']==pin(end_path)
         and identify(owner['pid'])!=tuple(owner['identity'])
         and timestamp(probe['closed_at'])<=timestamp(order['start_at'])<=timestamp(a['at']),
         'TECHNICAL_WAIT_RELEASE_AND_FISCAL_HANDOFF_ORDER')
    release(lock,owner,parent,probe,openers)
    candidates = sorted((TRUN/'native').glob('192707_segment*/compute.exit.json'))
    need(len(candidates)==6 and [checked(p) for p in queue['compute_waits']]==candidates
         and checked(queue['check_wait'])==TRUN/'native/192707_isolated_check/check.exit.json','EXACT_SIX_PLUS_ONE_NATIVE_WAITS')
    phases = {'compute':queue['compute_waits'],'check':[queue['check_wait']]}
    for phase,refs in phases.items():
        need(all(wait(checked(r),phase)['pid'] not in openers for r in refs),'TECHNICAL_DESCENDANT_STILL_OWNS_LEASE')
    structural = read(checked(queue['native_readback']))
    need(structural['record']['native']==192707 and structural['record']['keys']==79632
         and structural['structure_differences']==0,'ORIGINAL_STRUCTURAL_TERMINAL_DRIFT')
    issue = read(TED)
    ar = issue['independent_arithmetic']
    rolling, = [r for r in ar['results'] if r['family']=='rolling_lag']
    bad = read(checked(rolling['receipt']))
    reproduce = read(TECH/'MODERATOR_STD_DISCREPANCY_READBACK.json')
    need(Path(rolling['receipt']['path'])==TECH/'independent_receipt/arithmetic/ROLLING_VERIFICATION.json'
         and reproduce['original_failure']['sha256']==rolling['receipt']['sha256']
         and issue['status']=='ISSUES' and issue['native']==192707 and issue['new_structural_keys']==79632
         and issue['formal_keys_added']==issue['formal_batch_years_added']==issue['formal_ledger_writes']==0
         and ar['status']=='ISSUES_INDEPENDENT_SUBSET' and ar['executed_real_comparisons']==5292
         and rolling['exit_code']==2 and rolling['differences']==bad['mismatch_count']==3
         and all(row['factor']=='QLIB::STD' for row in reproduce['values']) and len(reproduce['values'])==3,
         'TECHNICAL_NUMERIC_FAILURE_EVIDENCE_MUST_BE_PRESERVED')
    return {'scope':TS,'former_owner':owner,'supervisor_wait':pin(end_path),'release_probe':pin(probe_path),
            'native_terminals':phases,'native_structural_keys':79632,'completion_evidence':pin(TED),
            'technical_status':'ISSUES','numeric_status':ar['status'],'numerical_comparisons':5292,'numerical_failures':3,
            'numerical_factor':'QLIB::STD','failure_refs':[rolling['receipt'],pin(TECH/'MODERATOR_STD_DISCREPANCY_READBACK.json')],
            'formal_adopted':False,'formal_keys_added':0,'scheduling_only':True}


def actual_fiscal(item,proof,lock,identify,openers):
    order,a = active_fiscal_order()
    r = pin(FORDER)
    need(proof['original_fiscal_order']==r and proof['staging']==pin(FSTAGE),'FISCAL_SIGNED_ORDER_OR_VERSION')
    final = FRUN/'final_live_readback.json'
    need(final.is_file(),'FISCAL_NATIVE_TERMINAL_NOT_AVAILABLE')
    need(checked(proof['completion_evidence'])==final and
         read(final)['task_identity']==read(FSTAGE)['baseline']['task_identity'],'FISCAL_FROZEN_READBACK_IDENTITY')
    origin = {'pid':item['pid'],'identity':item['identity'],'path':str(REAL_LOCK),
              'device':a['lock_device'],'inode':a['lock_inode']}
    for phase in ('compute','check'):
        p = FRUN/f'{phase}.exit.json'
        need([checked(x) for x in proof['native_terminals'][phase]]==[p],'EXACT_FISCAL_NATIVE_WAIT_PATH')
        e = wait(p,phase)
        l = read(checked(e['launched']))
        i = read(FRUN/f'{phase}.identity.json')
        need(e['launched']==pin(FRUN/f'{phase}.launch.json') and e['pid']==l['pid']==i['pid']
             and i['ppid']==origin['pid'] and i['staged_sha256']==a['staged']['sha256']
             and (i['inherited_lock_device'],i['inherited_lock_inode'])==(origin['device'],origin['inode'])
             and e['pid'] not in openers,'FISCAL_NATIVE_PHASE_OWNER_OR_INHERITED_LEASE')
    sp,rp = [checked(proof[k]) for k in ('supervisor_wait','release_probe')]
    need(sp.is_relative_to(FISCAL) and rp.is_relative_to(FISCAL),'FISCAL_SIGNED_PROOF_PATH')
    parent,probe = wait(sp),read(rp)
    need(probe['native_parent_wait']==proof['supervisor_wait'] and identify(origin['pid'])!=tuple(origin['identity'])
         and timestamp(parent['exited_at'])>=timestamp(read(FRUN/'check.exit.json')['at'])>=timestamp(order['start_at']),
         'FISCAL_OWN_WAIT_AFTER_B_REQUIRED')
    release(lock,origin,parent,probe,openers)


def validate_live(order,identify,*,list_openers=observed_openers):
    entries = order['predecessors']
    need([r['scope'] for r in entries]==[TS,FS],'EXACT_TECHNICAL_THEN_FISCAL_PREDECESSOR_ORDER')
    lock = order['shared_lock']
    openers = list_openers(REAL_LOCK)
    ready = actual_technical(lock,identify,openers)
    t,f = entries
    for x in (t,f):
        proof = read(checked(x['verified_terminal_and_release']))
        need(proof['scope']==x['scope'] and proof['issuer_chat']==ISSUER
             and proof['disposition']=='NATIVE_COMPLETE_AND_RELEASED' and proof['scheduling_only'] is True,
             'SIGNED_SCHEDULING_DISPOSITION_REQUIRED '+x['scope'])
        if x is t:
            owner = ready['former_owner']
            need((x['pid'],x['identity'])==(owner['pid'],owner['identity']) and
                 all(proof[k]==ready[k] for k in ('supervisor_wait','release_probe','native_terminals','completion_evidence',
                     'technical_status','numeric_status','numerical_failures','formal_adopted','formal_keys_added')),
                 'TECHNICAL_NUMERIC_FAILURE_OR_ORIGINAL_TERMINAL_CHANGED')
        else:
            actual_fiscal(x,proof,lock,identify,openers)
    return {'technical':t['verified_terminal_and_release'],'fiscal':f['verified_terminal_and_release'],
            'technical_status':'ISSUES','technical_numerical_failures':3,'technical_formal_credit':0}
