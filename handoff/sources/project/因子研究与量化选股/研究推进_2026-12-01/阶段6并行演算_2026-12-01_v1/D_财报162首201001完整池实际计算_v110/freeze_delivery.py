"""Freeze evidence from the native D110 run, leaving D109 and its outputs in place."""

from collections import Counter
import json
from pathlib import Path
import re

from readback import HERE, RUN, D109, pin, read, write


def main():
    check=read(HERE/'readback.json')
    terminal=read(HERE/'terminal_receipt.json')
    launch=read(HERE/'launch_receipt.json')
    initial=read(HERE/'launch_failure_receipt.json')
    control=read(D109/'CODE_READY.json')
    log=(HERE/'producer_canonical.log').read_text()
    process_elapsed=re.search(r'^\s*(\d+\.\d+) real\s+\d+\.\d+ user',log,re.M)
    process_rss=re.search(r'^\s*(\d+)\s+maximum resident set size',log,re.M)
    runtime=dict(wall_seconds=float(process_elapsed.group(1)) if process_elapsed else None,
                 peak_rss_bytes=int(process_rss.group(1)) if process_rss else None)
    assert initial['prepared_returned']==initial['prepared_bytes']==initial['commits']==0
    assert initial['native_exit']==1 and (HERE/'producer_native.exit').read_text().strip()=='1'
    assert launch['start']['release']['sha256']==initial['release_sha256']
    assert pin(D109/'delivery_manifest.json')==control['manifest']
    assert terminal['exit']==check['native_exit']
    result=check['producer_result']
    success=terminal['exit']==0
    if success:
        final=read(Path(result['path']))
        assert runtime['peak_rss_bytes']==final['rss_bytes'] and runtime['wall_seconds'] is not None
        assert not check['pending'] and not check['uncommitted']
        assert check['actual_keys']==420390 and check['actual_sample_keys']==2916
    write(HERE/'execution_receipt.json',dict(status='D110_COMPLETED_PENDING_INDEPENDENT_VALUE_QA'
         if success else 'D110_FAILED_NO_AUTOMATIC_REREAD',launch=launch,terminal=terminal,
         initial_prepared_zero_failure=pin(HERE/'launch_failure_receipt.json'),
         runtime=runtime,producer_result=result,readback=pin(HERE/'readback.json'),
         original_financial_or_zip_reads=0,independent_answer_reads=0,effects=0,
         prepared_returned_files=check['returned_files'],prepared_returned_bytes=check['returned_bytes'],
         committed_buckets=check['actual_buckets'],actual_keys=check['actual_keys']))
    members={p.name:pin(p) for p in sorted(HERE.iterdir()) if p.is_file()}
    write(HERE/'delivery_manifest.json',dict(status='D110_FROZEN_REAL_PRODUCER_HANDOFF' if success
         else 'D110_FROZEN_FAILURE_HANDOFF',members=members,linked_run=str(RUN),
         linked_index=pin(HERE/'output_index.json'),producer_control=pin(D109/'CODE_READY.json'),
         linked_ledger=check['ledger'],exact_key_count=check['actual_keys'],
         prespecified_case_count=check['actual_sample_keys'],canonical_typed_rows_sha256=check['global_typed_rows_sha256'],
         independent_value_qa_passed=False,full_history=False,effects=False))
    manifest=pin(HERE/'delivery_manifest.json')
    write(HERE/('RESULT_READY.json' if success else 'FAILURE_READY.json'),
          dict(manifest=manifest,run_index=pin(HERE/'output_index.json'),readback=pin(HERE/'readback.json'),
               producer_result=result,status='D110_READY_FOR_INDEPENDENT_COMPARE' if success else 'D110_FAILED_STOPPED'))
    assert all(pin(HERE/name)==p for name,p in members.items())
    print('D110_DELIVERY',manifest['sha256'],len(members),runtime,check['states'])


if __name__=='__main__':
    main()
