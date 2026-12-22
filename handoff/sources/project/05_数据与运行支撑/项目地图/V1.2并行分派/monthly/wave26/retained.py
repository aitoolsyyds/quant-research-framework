"""Read retained checkpoint controls in frozen order without touching payload bodies."""
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from prepare import HERE, HIST, REAL_LOCK, checked, guard, need, pin, read, seal


def metadata_only(records, inventory, processes):
    results = []
    for row in sorted(records,key=lambda r:(r['scope'].split('.')[-1],r['scope'].split('.')[-2])):
        scope = row['scope']
        folder = Path(row['historical_root'])
        if not row['plans']:
            continue
        plan = read(checked(row['plans'][0]))
        part_expectations = {
            f'{role}_{part["sequence"]:02d}':part for role,lane in plan['phase_keys'].items() for part in lane['microbatches']}
        controls = []
        checked_files = 0
        for name, wrapper in sorted(row['matched_parts'].items()):
            c = read(checked(wrapper['commit']))
            need(c['part']==name and c['keys']==part_expectations[name]['keys']==wrapper['keys']
                 and c['key_sha256']==part_expectations[name]['expected_canonical_key_sha256'],'RETAINED_CHECKPOINT_SCOPE_CHANGED')
            members = c['files']
            for ref in (*members.values(),*c.get('coordinate_pins',[])):
                path = Path(ref['path'])
                need(path.is_relative_to(folder) and path.resolve()==path and path.stat().st_size==ref['bytes'],
                     'RETAINED_PATH_OR_LENGTH_CHANGED '+str(path))
                checked_files += 1
            controls.append(wrapper['commit'])
        scope_row = inventory[scope]
        bucket,year = scope.split('.')[1:]
        ready = HIST/'month61_remaining_preparation'/f'bucket_{bucket}'/'EXPECTED_READY.json'
        frozen = read(ready)['years'].get(year) if ready.is_file() else None
        expected_match = bool(frozen and (
            frozen['full_keys'],frozen['full_key_sha256'],frozen['sample_keys'],frozen['sample_keys_sha256'])==(
            scope_row['keys'],scope_row['full_key_sha256'],scope_row['source_expectation_keys'],scope_row['source_expectation_keys_sha256']))
        state = HIST/'month61_remaining_native/native_state/attempts'/scope
        native_exits = [pin(p) for p in sorted(state.glob('*/exit.json'))]
        owner = [line for line in processes if scope in line and 'processes.py worker ' in line
                 and line.split(maxsplit=3)[2].startswith(('T','Z'))]
        results.append({'scope':scope,'plan':row['plans'][0],'present_commit_controls':controls,
            'metadata_member_checks':checked_files,'metadata_only':True,'exact_frozen_B_installed':expected_match,
            'frozen_B_ready':pin(ready) if expected_match else None,'archived_native_exits':native_exits,
            'paused_or_zombie_process_records':owner,'missing_parts':{name:part_expectations[name]['keys'] for name in row['missing_parts']},
            'keys_with_commit_metadata':row['matched_structural_keys'],'frozen_keys':row['full_expected_keys'],
            'bookable_now':False})
    return results


def main():
    sys.addaudithook(guard({},[]))
    scanned = pin(HERE/'WHOLE_HORIZON_RETAINED_SCAN.json')
    scan = read(checked(scanned))
    q = read(HERE/'QUEUE_AND_RETAINED_OUTPUTS.json')
    inventory_rows = read(checked(q['inventory']))['rows']
    inventory = {f'month61.{r["bucket"]:02}.{r["year"]}':r for r in inventory_rows}
    ps = subprocess.check_output(['ps','-ww','-axo','pid,ppid,stat,command'],text=True).splitlines()[1:]
    results = metadata_only(scan['other_retained_partial_controls'],inventory,ps)
    need(len(results)==len(scan['other_retained_partial_controls']) and not scan['read_only_adoption_candidates'],
         'RETAINED_PRODUCT_SCAN_REQUIRES_REPRIORITIZATION')
    closest = [r['scope'] for r in results if 0<len(r['missing_parts'])<=2]
    result = seal(HERE/'RETAINED_CHECKPOINT_READBACK.json',{'status':'PARTIAL_ARCHIVES_READ_ONLY',
          'whole_scope_scan':scanned,'closest_to_completion':closest,'partial_scopes':results,'complete_reusable_scopes':[],
          'payload_bodies_opened':False,'lock_opened':False,'formal_write':False,'recovery_started':False})
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':
    main()
