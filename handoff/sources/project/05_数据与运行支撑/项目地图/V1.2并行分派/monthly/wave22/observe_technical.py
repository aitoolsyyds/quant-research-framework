"""Read signed predecessor references and observable lease metadata without opening the lease."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
from zoneinfo import ZoneInfo

from preflight import DAILY,DAY_FORMAL,HERE,MONTH_FORMAL,TECH,REAL_LOCK,checked,need,pin,read,seal
from predecessor import ISSUER,SCOPE,TECH_RESULT


def main():
    signed = pin(TECH/'COORDINATOR_SLOT.json')
    order = read(checked(signed))
    journal = [json.loads(l) for l in (TECH/'TRIALS.jsonl').read_bytes().splitlines()]
    acquired, = [r for r in journal if r['event']=='LOCK_ACQUIRED']
    st = REAL_LOCK.stat()
    need(order['issuer_chat']==ISSUER and order['task']==SCOPE and order['decision']=='RUN_THIS_SEGMENT_IN_EXISTING_QUEUE'
         and acquired['slot']==signed and (acquired['path'],acquired['device'],acquired['inode'])==(str(REAL_LOCK),st.st_dev,st.st_ino),
         'ORIGINAL_TECHNICAL_SLOT_OR_ACQUISITION_DRIFT')
    labels = []
    for p in order['predecessors']:
        v = read(checked(p['resolution']))
        need(v['scope']==p['scope'] and v['issuer_chat']==ISSUER,'SIGNED_NATIVE_QUEUE_PREDECESSOR_SCOPE')
        if v['disposition']=='NATIVE_COMPLETE_AND_RELEASED':
            checked(v['completion_evidence'])
            for refs in v['native_terminals'].values():
                for ref in refs:
                    checked(ref)
        labels.append({'scope':p['scope'],'resolution':p['resolution'],'disposition':v['disposition']})
    need([a['scope'] for a in labels[-2:]]==['other39-daily6.53.2023','month61.33.2014'],'PRIOR_PAIR_NOT_IN_ORIGINAL_TECH_QUEUE')
    occ = subprocess.run(['lsof','-nP','-t','--',str(REAL_LOCK)],capture_output=True,text=True)
    need(occ.returncode in [0,1] and not occ.stderr,'LEASE_READ_ONLY_METADATA_ERROR')
    openers = sorted({int(p) for p in occ.stdout.splitlines() if p.isdecimal()})
    launched = [(TECH/'2010_03_192707/native').glob(pattern) for pattern in ('192707_segment*/compute.launch.json','192707_isolated_check/check.launch.json')]
    launch_refs = [pin(p) for group in launched for p in sorted(group)]
    report = {'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'scope':SCOPE,'signed_slot':signed,
              'signed_earlier_dependencies':labels,'actual_acquisition':acquired,
              'original_wait_file_present':(TECH/'EXECUTION_SUPERVISOR_EXIT.json').is_file(),
              'original_terminal_present':TECH_RESULT.is_file(),'observed_openers':openers,
              'technical_parent_open_descriptor_observed':acquired['pid'] in openers,'technical_native_launches':launch_refs,
              'latest_journal_event':journal[-1],'prior_month_formal':pin(MONTH_FORMAL),'prior_day_formal':pin(DAY_FORMAL),
              'lease_open_attempted':False,'positive_release_inferred':False,'production_or_formal_write':False}
    print(json.dumps(seal(HERE/'TECHNICAL_RELEASE_OBSERVATION.json',report),ensure_ascii=False))


if __name__=='__main__':
    main()
