"""Check actual Month29 formal readiness and admit only a separately approved record."""
import argparse
import json
import os
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import proof as P
import transaction as T

B, need, pin = P.B, P.need, P.pin


def restrict(*, formal=False, private=False):
    def guard(event,args):
        allowed = (HERE,T.WORK,T.CTL) if formal else (HERE,)
        def inside(path):
            return any(path.is_relative_to(a) for a in allowed)
        if event.startswith('socket.') or event == 'sqlite3.connect':
            raise PermissionError('NO_NETWORK_OR_SQLITE')
        if event in {'fcntl.lockf','fcntl.flock'} and not (formal or private):
            raise PermissionError('NO_LEASE_IN_READBACK')
        if event == 'open' and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            mods = args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
            need(path != B.LOCK and (not path.name.endswith('.lock') or (formal or private) and inside(path))
                 and (not mods or inside(path)), 'PRODUCTION_LOCK_AND_UNAPPROVED_WRITES_FORBIDDEN')
            need(path.suffix not in {'.parquet','.npz','.zip','.gz','.zst','.npy'}, 'FORMAL_ADAPTER_METADATA_ONLY')
        if event in ('os.rename','os.symlink','os.link','os.remove','os.mkdir','os.rmdir','os.truncate'):
            n = 2 if event in ('os.rename','os.symlink','os.link') else 1
            need(all(inside(Path(os.fsdecode(x)).resolve()) for x in args[:n]), 'UNAPPROVED_FORMAL_MUTATION')
    sys.addaudithook(guard)


def publish_private(path, value):
    with path.open('x') as out:
        json.dump(value,out,ensure_ascii=False,indent=2,allow_nan=False)
        out.write('\n')
        out.flush()
        os.fsync(out.fileno())
    return pin(path)


def current():
    if (T.WORK/'active.json').is_file():
        raise P.Pending('ACTUAL_SHARED_FORMAL_WRITER_JOURNAL_IN_PROGRESS')
    first = T.snapshot(T.CTL)
    need(T.digests(T.snapshot(T.CTL)) == T.digests(first) and not (T.WORK/'active.json').is_file(),
         'FORMAL_BOOKS_CHANGED_DURING_READ_ONLY_SNAPSHOT')
    return first


def review():
    inventory = T.frozen_inventory()
    state = current()
    need(not T.slot_events(state), 'MONTH29_ALREADY_FORMALLY_PRESENT_USE_READBACK')
    truth = P.evidence()
    baseline = T.totals(state)
    return {'status':'MONTH29_MULTI_OWNER_ACTUAL_RECEIPTS_INDEPENDENTLY_VERIFIED', 'scope':P.SCOPE,
            'acceptance_contract':P.CONTRACT, 'inventory':inventory, 'evidence':truth,
            'baseline':T.digests(state),'observed_axis':baseline,'projected_axis':[baseline[0]+1,baseline[1]+P.KEYS],
            'formal_write':False,'new_numeric_arithmetic':False}


def checked_private(path,digest):
    need(path is not None and path.resolve() == path and path.is_relative_to(HERE), 'EXACT_COORDINATOR_PRIVATE_REF')
    ref = pin(path)
    need(ref['sha256'] == digest, 'PINNED_COORDINATOR_REF_DRIFT')
    return ref, P.exact(ref)


def save_review(folder, value):
    state = current()
    need(T.digests(state) == value['baseline'], 'BOOKS_MOVED_BEFORE_REVIEW_SEAL_USE_NEW_REVIEW')
    preimage = folder/'before'
    preimage.mkdir()
    copies = {}
    for name, raw in state['raw'].items():
        path = preimage/name
        with path.open('xb') as out:
            out.write(raw)
            out.flush()
            os.fsync(out.fileno())
        copies[name] = pin(path)
    return publish_private(folder/'REVIEW.json', value | {'actual_book_copies':copies})


def accepted(args):
    ref, approve = checked_private(args.approval,args.sha256)
    release = pin(HERE/'RELEASE.json')
    sealed = P.exact(release)
    need(approve['status'] == 'MAIN_COORDINATOR_APPROVED_MONTH29_MULTI_OWNER_FORMAL_ADOPTION'
         and approve['scope'] == P.SCOPE and approve['acceptance_contract'] == P.CONTRACT
         and approve['issuer_chat'] == B.ISSUER and approve['release'] == release
         and approve['authorized_formal_write'] is True and approve['calculation_only'] is True
         and all(B.verify(item) == HERE/name for name,item in sealed['runtime_sources'].items()),
         'EXACT_SEPARATE_COORDINATOR_ADOPTION_APPROVAL_REQUIRED')
    proof_ref = approve['review']
    path = B.verify(proof_ref)
    need(path.parent.parent == HERE and path.name == 'REVIEW.json', 'EXACT_SEALED_PRIVATE_REVIEW_REQUIRED')
    proof = P.exact(proof_ref)
    truth = P.evidence()
    need(proof['status'] == 'MONTH29_MULTI_OWNER_ACTUAL_RECEIPTS_INDEPENDENTLY_VERIFIED' and proof['scope'] == P.SCOPE
         and proof['acceptance_contract'] == P.CONTRACT and proof['evidence'] == truth
         and proof['inventory'] == T.frozen_inventory() and approve['baseline'] == proof['baseline']
         and approve['same_inode_release'] == truth['same_inode_release'] and approve['native_custody'] == truth['native_custody']
         and P.at(P.exact(truth['same_inode_release'])['at']) <= P.at(approve['approved_at']) <= B.now()
         and proof['formal_write'] is False, 'EXACT_APPROVED_CUSTODY_OR_ACTUAL_RELEASE_MISMATCH')
    record = {'scope':P.SCOPE,'formal_keys':P.KEYS,'independent_samples':P.SAMPLES,'acceptance':ref,
              'acceptance_contract': P.CONTRACT,'inventory':proof['inventory'],'receipt':truth['original_B_comparison'],
              'independent_review':proof_ref,'native':{'recovered_original_A':truth['native_recovered_A'],
              'actual_multi_owner_B':truth['native_multi_owner_B'],'actual_outer_wait':truth['actual_parent_wait'],
              'same_inode_release':truth['same_inode_release'],'retained_old_A_real_failed_terminal':truth['old_A_real_failed_terminal'],
              'retained_original_prefix':truth['old_A_retained_prefix']},'full_key_sha256':P.FULL_SHA,
              'sample_key_sha256':P.SAMPLE_SHA,'all_keys_independent_arithmetic':False,'effects':False}
    preimage = path.parent/'before'
    copies = proof['actual_book_copies']
    need(set(copies) == set(T.L.NAMES) and all(B.verify(v) == preimage/name for name,v in copies.items()),
         'EXACT_REVIEWED_PREIMAGE_FILE_BINDING')
    snapshot = T.snapshot(preimage)
    need(T.digests(snapshot) == proof['baseline'] and T.totals(snapshot) == proof['observed_axis'],
         'APPROVED_ACTUAL_BOOK_PREIMAGE_DRIFT')
    return record, snapshot


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('gate','review','plan','post','readback'))
    parser.add_argument('--label')
    parser.add_argument('--approval',type=Path)
    parser.add_argument('--sha256')
    args=parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, 'EXACT_ISOLATED_PYTHON')
    if args.mode == 'post':
        need(os.environ.get('CODEX_THREAD_ID') == B.ISSUER,'MAIN_CONTROLLER_ONLY_TO_POST')
    restrict(formal=args.mode=='post')
    if args.mode in ('gate','review'):
        value=review()
        if args.mode == 'review':
            need(re.fullmatch(r'review_[a-zA-Z0-9_]{1,45}',args.label or ''),'NEW_EXACT_PRIVATE_REVIEW_LABEL')
            folder=HERE/args.label
            folder.mkdir()
            value={'review':save_review(folder,value),'formal_write':False}
        return value
    record, before = accepted(args)
    if args.mode == 'post':
        result=T.post(T.CTL,T.WORK,record,before)
        return result | {'status':'MONTH29_MULTI_OWNER_FORMAL_TRANSACTION_READ_BACK'}
    state=current()
    if args.mode == 'readback':
        prior=T.exact_existing(state,record)
        if prior is None:
            raise P.Pending('WAIT_FOR_REAL_MONTH29_ONE_FORMAL_EVENT')
        return {'status':'MONTH29_2012_ACTUAL_FORMAL_READBACK','event':prior,'axis':T.totals(state),
                'books':T.digests(state),'repeat_credit':0,'formal_write':False}
    if T.exact_existing(state,record) is None and T.digests(state) != T.digests(before):
        raise P.Pending('CURRENT_ORIGINAL_BOOKS_MOVED_REVIEW_EXACT_NEW_BASELINE')
    added, new = T.plan(T.CTL,state,record)
    return {'status':'MONTH29_EXACT_ORIGINAL_FORMAL_PLAN','candidate':record, 'actual_before':T.totals(state),
            'projected_after':T.totals({'raw':new}) if added else T.totals(state),'eligible':added,'formal_write':False}


if __name__ == '__main__':
    try:
        answer, code = main(), 0
    except P.Pending as error:
        answer, code = {'status':'PENDING_PRESERVE','reason':str(error),'formal_write':False},75
    except (ValueError,KeyError,TypeError,OSError,AssertionError) as error:
        answer, code = {'status':'REFUSED_PRESERVE','reason':str(error),'formal_write':False},2
    print(json.dumps(answer,ensure_ascii=False))
    raise SystemExit(code)
