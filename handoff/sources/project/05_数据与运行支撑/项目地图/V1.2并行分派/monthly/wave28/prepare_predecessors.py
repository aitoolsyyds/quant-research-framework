"""Show only observed position and preview predecessor resolution bodies for the issuer."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
import queue_next
from production_binding import CROSS_SCOPE, FISCAL_SCOPE, ISSUER, PRIOR, REAL_LOCK, checked, need, pin, read
from pair_parent import now, observed_openers, runtime


def evidence(queue, release_path=None, formal_path=None, *, identity, openers):
    lock = queue['lock']
    last = read(checked(queue['previous_daily']))
    c = read(checked(queue['cross_terminal']))['cross_and_joint']
    cross_result = read(checked(c['cross_result']))
    take = read(checked(cross_result['acquisition']))
    f = Path(queue['fiscal_root'])
    who = read(checked(queue['fiscal_live_identity']))

    def row(scope,pid,ident,**proof):
        return (dict(scope=scope,pid=pid,identity=ident),
                dict(scope=scope,issuer_chat=ISSUER,disposition='NATIVE_COMPLETE_AND_RELEASED',**proof))

    prior_entry = row(PRIOR,last['pid'],last['identity'],
        **{k:last[k] for k in ('completion_evidence','native_terminals')},
        parent_wait=last['pair_parent_wait'],lock_release=last['same_inode_release'])
    c_entry, c_body = row(CROSS_SCOPE,take['pid'],take['identity'],
        completion_evidence=c['cross_result'],native_terminals={k:[v] for k,v in c['cross_native_exits'].items()},
        parent_wait=c['cross_parent_wait'],parent_launch=c['cross_parent_launch'],lock_release=queue['cross_terminal'])
    _, cross_end, cross = queue_next.cross(c_entry,c_body,queue,lock,identity,openers)
    paths = {'original_admission':f/'run-001/admission.json','compute_wait':f/'run-001/compute.exit.json',
             'B_wait':f/'run-001/check.exit.json','fiscal_verification':f/'VERIFICATION.json',
             'actual_parent_wait':f/'moderator_native_launch/WAIT.json',
             'exclusive_same_inode_close':release_path, 'formal_transaction_receipt':formal_path}
    present = {label:pin(path) for label,path in paths.items() if path is not None and path.is_file()}
    missing = sorted(set(paths)-present.keys())
    result = {'status':'WAITING_FOR_ACTUAL_FISCAL_EVIDENCE','at':now(),'cross':cross,
              'actual_fiscal_pid':who['pid'],'original_fiscal_parent_live':identity(who['pid'])==tuple(who['identity']),
              'same_inode_descriptor_pids':openers,'observed':present,'missing':missing,
              'production_started':False,'production_lock_opened':False,'signature_issued':False}
    if missing:
        return result
    entry,body = row(FISCAL_SCOPE,who['pid'],who['identity'],
        completion_evidence=present['fiscal_verification'],
        native_terminals={'compute':[present['compute_wait']],'check':[present['B_wait']]},
        admission=present['original_admission'],parent_wait=present['actual_parent_wait'],
        lock_release=present['exclusive_same_inode_close'],formal_receipt=present['formal_transaction_receipt'])
    began,closed,fiscal = queue_next.fiscal(entry,body,queue,lock,identity,openers)
    need(cross_end<=began<=closed,'ACTUAL_FISCAL_BEFORE_CROSS_RELEASE')
    # These are unsigned input bodies. The original issuer seals them for the live request.
    result.update(status='ACTUAL_PREDECESSORS_READY_FOR_ISSUER_REVIEW',fiscal=fiscal,
                  unsigned_entries_and_resolutions=[prior_entry,(c_entry,c_body),(entry,body)])
    return result


def main():
    from coordinator import load_release, daily_entry
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--release-sha256',required=True)
    p.add_argument('--fiscal-release',type=Path)
    p.add_argument('--fiscal-formal',type=Path)
    a = p.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'REQUIRE_I_B')
    _,c = load_release(a.release_sha256)
    _,identity,_ = runtime(c['installed'])
    daily_entry(c)
    release, formal = [v.resolve() if v is not None else None for v in (a.fiscal_release,a.fiscal_formal)]
    result = evidence(c['queue'],release,formal,identity=identity,openers=observed_openers(REAL_LOCK))
    print(json.dumps(result,ensure_ascii=False))
    return 75 if result['missing'] else 0


if __name__=='__main__':
    raise SystemExit(main())
