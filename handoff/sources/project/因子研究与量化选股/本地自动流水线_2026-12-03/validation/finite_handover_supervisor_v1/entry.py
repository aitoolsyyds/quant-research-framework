"""Opt-in entry: control plan, or a separately adopted one-shot local rehearsal."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess

from real_world import CTL, HERE, Real, doc
from supervisor import require, supervise

AUTH=CTL/'有限监督器v1真实财报恢复采用_v1.json'


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest='action',required=True)
    sub.add_parser('plan')
    r=sub.add_parser('run')
    r.add_argument('out',type=Path)
    r.add_argument('--adoption-sha256',required=True)
    a=p.parse_args()
    try:
        world=Real()
        if a.action=='plan':
            status=world.snapshot()
            print(json.dumps(dict(status='FROZEN_HANDOVER_PLAN_ONLY',scope=world.scope,
                old_owner=world.old_owner,observed_owner=status['owner'],
                original_owner_currently_live=world.process(world.old_owner['pid'])==
                    (world.old_owner['pgid'],world.old_owner['start_identity']),
                real_processes_launched=0,effects=False),ensure_ascii=False))
            return 0
        require(a.out.parent==HERE and a.out.name=='real_once' and not a.out.exists(),
                'EXACT_SINGLE_REAL_REHEARSAL_OUTPUT')
        authority,_=doc(AUTH,{'sha256':a.adoption_sha256})
        manifest,pin=doc(HERE/'delivery_manifest.json')
        require(authority['schema_version']==1 and
                authority['status']=='ROOT_ADOPTED_ONE_FINITE_FISCAL_RECOVERY_REHEARSAL'
                and authority['supervisor_manifest']==pin and authority['bundle']==world.binding
                and authority['old_scheduler']==world.old_owner and authority['target']==world.target
                and authority['work_dir']==str(a.out) and authority['pause_at_atomic_commit_threshold']==1
                and authority['stage']=='calculation_correctness_only'
                and authority['efficacy_authorized'] is False and type(authority['timeout_hours']) is int
                and 1<=authority['timeout_hours']<=24,'EXACT_ROOT_ONE_SHOT_ADOPTION')
        for ref in manifest['code_files']:
            f=Path(ref['path'])
            require(f.parent==HERE and sha256(f.read_bytes()).hexdigest()==ref['sha256'],
                    'SUPERVISOR_CODE_DRIFT')
        result=supervise(world,a.out,authority['timeout_hours'])
        print(json.dumps(result,ensure_ascii=False))
        return 0
    except (ValueError,OSError,KeyError,TypeError,AttributeError,RuntimeError,sqlite3.Error,
            subprocess.SubprocessError) as e:
        print(json.dumps(dict(status='HALTED_WITHOUT_RETRY',reason=str(e),effects=False),ensure_ascii=False))
        return 2

if __name__=='__main__':
    raise SystemExit(main())
