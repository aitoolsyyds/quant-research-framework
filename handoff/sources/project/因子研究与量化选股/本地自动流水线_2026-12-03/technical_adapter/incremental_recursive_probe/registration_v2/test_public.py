"""Exercise the v2 native terminal proof and reject partial/forged results."""
import json
import os
from pathlib import Path
import subprocess
import sys

from entry import HERE,PIPELINE,PROBE_V2,PYTHON,compute_identity,document,encoded,require,verify_exact_artifact

sys.path.insert(0,str(PIPELINE/'scheduler_v2'))
from pipeline import terminal_proof
from processes import completion_proof,launch_proof


def fail(what,fn,reason):
    try:
        fn()
    except (ValueError,FileNotFoundError) as e:
        require(reason in str(e),what+': '+repr(e))
    else:
        raise AssertionError(what)


def main():
    folder=HERE/'public_fixture'
    folder.mkdir()
    attempt=folder/'native_compute'
    attempt.mkdir()
    def put(path,value):
        raw=encoded(value)
        with path.open('xb') as st:
            st.write(raw)
    # Use the actual v2 worker supervision path with a synthetic command.
    # It does not open SQLite or an output directory of a real task.
    identity_file=folder/'synthetic_pid.txt'
    command=[str(PYTHON),'-B','-c',
             'import os,sys,time; from pathlib import Path; time.sleep(.15); Path(sys.argv[1]).write_text(str(os.getpid()))',
             str(identity_file)]
    token='REDACTED'
    fd=os.open(folder/'synthetic_lease',os.O_CREAT|os.O_EXCL|os.O_RDONLY,0o600)
    try:
        p=subprocess.run([str(PYTHON),'-B',str(PIPELINE/'scheduler_v2/processes.py'),'worker',
                          str(attempt),token,str(fd),*command],start_new_session=True,pass_fds=(fd,),check=False)
    finally:
        os.close(fd)
    require(p.returncode==0,'NATIVE_PUBLIC_WORKER_EXIT')
    launched=launch_proof(attempt,token)
    complete=completion_proof(attempt,launched)
    terminal=terminal_proof(attempt,launched,complete)
    put(attempt/'exit.json',terminal|dict(phase='compute',reason=None,supervisor_exit=p.returncode))
    expected_pid=int(identity_file.read_text())
    proof=compute_identity(attempt,command,expected_pid)
    require(len(proof)==4,'EXACT_NATIVE_PROOF_CLOSURE')
    fail('wrong_pid',lambda:compute_identity(attempt,command,expected_pid+1),'COMPUTE_TERMINAL_PID_EXIT_OR_PROOFS')
    fail('wrong_argv',lambda:compute_identity(attempt,command+['wrong'],expected_pid),'COMPUTE_NATIVE_CLAIM_ARGV_OR_PID_DRIFT')
    fail('no_terminal',lambda:compute_identity(folder,command,expected_pid),'exit.json')
    partial=folder/'partial'
    partial.mkdir()
    exact_plan,_=document(PROBE_V2/'matched_plan.json')
    shard=dict(pid=expected_pid,scope=948,canonical_equal=True,effects=False,
               counts=dict(structure=dict(mode='full',checked=948,expected=948,differences=0),
                           numeric=dict(mode='prespecified_sample',checked=12,expected=12,differences=0)),
               baseline=exact_plan['baseline'],prepared_read_once=exact_plan['prepared_once'],
               reuse={'stc_hits':2,'ht_hits':5,'rsi_hits':2})
    put(partial/'MATCHED_RESULT.json',shard)
    fail('exit_and_summary_without_artifact',
         lambda:verify_exact_artifact(None,exact_plan,partial),'READY.json')
    false_summary=folder/'false_counts'
    false_summary.mkdir()
    wrong=shard | dict(counts=shard['counts']|dict(numeric=dict(mode='prespecified_sample',checked=11,expected=12,differences=0)))
    put(false_summary/'MATCHED_RESULT.json',wrong)
    fail('incorrect_coverage',lambda:verify_exact_artifact(None,exact_plan,false_summary),'COVERAGE')
    drift=folder/'false_source'
    drift.mkdir()
    put(drift/'MATCHED_RESULT.json',shard|dict(prepared_read_once=[]))
    fail('wrong_source_pin',lambda:verify_exact_artifact(None,exact_plan,drift),'COVERAGE')
    record=dict(pid=os.getpid(),native_artificial_adapter_pid=expected_pid,native_artificial_exit=p.returncode,
                supervisor_pid=terminal['supervisor_pid'],proofs=len(proof),rejection_tests=6,
                actual_state_opened=False,real_quotes=0,real_formulas=0,effects=False)
    put(folder/'result.json',record)
    print(json.dumps(record),flush=True)


if __name__=='__main__':
    main()
