"""Read the settled 33/2014 outputs and build the original B posting record."""
from collections import Counter
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
SCOPE = 'month61.33.2014'
W20 = MONTHLY/'wave20'
RUN = W20/SCOPE
PRODUCT = RUN/'runs'/SCOPE
STATE = RUN/'native_state/attempts'/SCOPE
JOB = W20/'controller_runs/controller_20261208_1356'
TABLES = {'atoms','derived','dictionaries','facts','graphs','paths','states'}
STATES = ('FINITE','SOURCE_NULL','HELD')

sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import REAL_LOCK, checked, need, pin, read, seal
sys.path.insert(0,str(MONTHLY/'wave2'))
from finalize import exit_readback
from resume_monthly import EVENTS


def key_digest(keys):
    return hashlib.sha256(json.dumps(sorted(keys),ensure_ascii=False,sort_keys=True,separators=(',',':'),
                                     allow_nan=False).encode()).hexdigest()


def audit(event, args):
    if event!='open' or isinstance(args[0],int):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    need(path!=REAL_LOCK,'REAL_LOCK_OPEN_FORBIDDEN')
    flags = args[2]
    if flags & (os.O_RDWR|os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
        need(path.is_relative_to(HERE) or path==Path('/dev/null'),'READBACK_WRITE_OUTSIDE_LANE')
    if path.suffix.lower() in {'.parquet','.zip','.gz','.arrow','.feather','.sqlite','.sqlite3','.db','.zst','.npz'}:
        need(path.is_relative_to(PRODUCT),'READBACK_PAYLOAD_OUTSIDE_FINISHED_PRODUCT')


def structural(verified, ready, year, bparts):
    expected = year['expected_parts']
    parts = verified['parts']
    need(len(parts)==18 and set(parts)==set(expected)==set(bparts)
         and sorted(ready['commits'],key=lambda r:r['path'])==sorted(parts.values(),key=lambda r:r['path']),
         'EXACT_COMMITTED_SHARD_SET')
    check = {}
    coordinates = {}
    all_keys = {}
    for name in sorted(parts):
        folder = PRODUCT/'baseline'/name
        path = checked(parts[name])
        commit = read(path)
        need(path==folder/'commit.json' and commit['part']==name and commit['keys']==expected[name]['keys']
             and commit['key_sha256']==expected[name]['sha256'] and commit['complete_wire_match']
             and commit['no_intermediate_gzip'] and commit['result_origin']=='REAL'
             and set(commit['files'])==TABLES and bparts[name]=={k:commit[k] for k in ('keys','part','plain_sha256','states')},
             'FULL_PART_NATIVE_AND_B_BINDING '+name)
        for label, ref in commit['files'].items():
            need(checked(ref)==folder/f'{label}.parquet','SHARD_MEMBER_NOT_OWNED')
        for ref in commit['coordinate_pins']:
            p = Path(ref['path'])
            need(p.parent==PRODUCT/'native_coordinates' and p.suffix=='.parquet','COORDINATE_NOT_OWNED')
            if p not in coordinates:
                checked(ref)
                sidecar = p.with_suffix('.json')
                need(read(sidecar)==ref,'COORDINATE_SIDECAR_MISMATCH')
                coordinates[p] = {'body':ref,'sidecar':pin(sidecar)}
            else:
                need(coordinates[p]['body']==ref,'SHARD_COORDINATE_DIVERGENCE')
        source = {}
        for row in pq.read_table(folder/'dictionaries.parquet',columns=['family','index','bytes']).to_pylist():
            if row['family']=='source':
                doc = json.loads(row['bytes'])
                source[row['index']] = (doc['source_id'],doc['component_id'])
        facts = pq.read_table(folder/'facts.parquet',columns=['period','native','source','state','raw_bits']).to_pylist()
        reconstructed = {}
        for row in facts:
            state = STATES[row['state']]
            key = (str(row['period']),row['native'],*source[row['source']])
            need(key not in reconstructed and row['period']//100==2014 and (row['raw_bits'] is not None)==(state=='FINITE'),
                 'DUPLICATE_OR_INVALID_SHARD_KEY '+name)
            reconstructed[key] = state
        counts = dict(Counter(reconstructed.values()))
        digest = key_digest(reconstructed)
        need(not (all_keys.keys() & reconstructed.keys()) and len(reconstructed)==commit['keys']
             and digest==commit['key_sha256'] and counts==commit['states'],'INDEPENDENT_PART_KEY_OR_STATE_DRIFT '+name)
        all_keys.update(reconstructed)
        check[name] = {'commit':parts[name],'members':commit['files'],'reconstructed_unique_keys':len(reconstructed),
                       'keys_sha256':digest,'states':counts}
    need(len(all_keys)==31720 and key_digest(all_keys)==year['frozen_B_states']['full_key_sha256'],
         'FULL_RECONSTRUCTED_YEAR_HASH')
    return all_keys,check,coordinates


def main():
    sys.addaudithook(audit)
    c = read(W20/'PAIR_CONTRACT.json')
    verified = read(RUN/'VERIFIED.json')
    month = c['month']
    year = read(checked(month['year_readset']))
    node = read(checked(month['node']))
    joint = read(JOB/'RESULT.json')
    req = read(JOB/'REQUEST.json')
    slot = read(JOB/'JOINT_SLOT.json')
    lock = read(checked(joint['acquisition']))
    assert req['pid']==slot['controller_pid']==lock['pid']==91031
    need(joint['status']=='PASS_PAIR' and joint['shared_fd_closed'] and not joint['explicit_unlock']
         and joint['drain']['all_other_openers_gone'] and not joint['drain']['other_openers'], 'PAIR_NOT_CLOSED')
    outer_exits = {}
    for role, pid in (('month',91928),('daily',91820)):
        outer = JOB/f'{role}.exit.json'
        exit_row = read(outer)
        launch = read(checked(exit_row['launch']))
        need(exit_row==joint['waits'][role] and exit_row['source']=='OWN_SUBPROCESS_WAIT'
             and exit_row['pid']==launch['pid']==pid and launch['parent']==91031
             and launch['inherited_fd']==lock['fd'] and exit_row['native_exit']==0 and exit_row['interruption'] is None,
             'ORIGINAL_WRAPPER_NATIVE_WAIT '+role)
        checked(exit_row['stdout']); checked(exit_row['stderr'])
        outer_exits[role] = pin(outer)
    need(checked(joint['business']['month']['result'])==RUN/'VERIFIED.json' and verified['status']=='PASS',
         'MONTH_OUTER_ACCEPTANCE_BINDING')
    ready = read(checked(verified['ready']))
    r = read(checked(verified['B_receipt']))
    expect = read(checked(year['frozen_B_expected']))
    selected, = [f for f in expect['files'] if Path(f['path']).name=='prespecified_scope.json']
    fixed = read(checked(selected))['years']['2014']
    need(r['task_identity']==ready['task_identity']==node['identity']==month['identity']
         and r['task_id']==verified['scope']==ready['scope']==year['scope']==SCOPE
         and not (r['scope']['efficacy_authorized'] or verified['formal_write'] or ready['effects'])
         and r['status']=='passed' and r['complete'] and ready['input_io']['pid']==91933
         and not ready['input_io']['original_quote_opens'], 'YEAR_NATIVE_IDENTITY_OR_SCOPE')
    native = {}
    for phase, field, command, pid in (('compute','native_compute','command',91933),('check','native_B','check_command',93389)):
        path = STATE/f'{phase}-001/exit.json'
        result = exit_readback(path,node,command)
        o = read(path)
        need(result==verified[field] and result['adapter_pid']==pid and o['phase']==phase and o['attempt']==1
             and result['exit_code']==result['supervisor_exit']==0,'ORIGINAL_MONTH_NATIVE_PHASE '+phase)
        native[phase] = {'exit':pin(path),'pid':pid,'wall_seconds':result['seconds']}
    expected_counts = {'structure':{'mode':'full','checked':31720,'expected':31720,'differences':0},
                       'numeric':{'mode':'prespecified_sample','checked':1464,'expected':1464,'differences':0}}
    need(r['observed']['counts']==expected_counts and r['comparison']['passed']
         and (r['comparison']['abs'],r['comparison']['rel'])==(1e-12,1e-10),'B_CONTRACT_AND_TOLERANCE')
    receipt_pins = {x['path']:x for x in r['observed']['pins']}
    need(len(receipt_pins)==33 and len(r['artifacts'])==19 and all(
        x=={k:receipt_pins[x['path']][k] for k in ('path','sha256')} for x in r['artifacts'])
        and all(receipt_pins[x['path']]==x for x in (verified['ready'],native['compute']['exit'],verified['B_report'])),
        'NATIVE_SHORT_ARTIFACT_WIRE_OR_LINEAGE')
    for ref in receipt_pins.values():
        checked(ref)
    summary = verified['B_summary']
    report = read(checked(verified['B_report']))
    comp_path = STATE/'check-001/independent_comparison/comparison_2014.json'
    comp = read(comp_path)
    need(pin(comp_path)['sha256']==summary['result_sha256'] and summary==report['years']['2014']
         and report['pid']==93389 and comp['producer_pid']==91933
         and not any(report[k] for k in ('raw_market_opens','A73_quote_payload_opens','not_released_results_opened','labels_or_effects'))
         and not comp['structural_differences'] and not comp['independent_sample_differences']
         and summary['differences']==comp['difference_counts']=={'structure':0,'sample':0}
         and summary['max_abs_error']==comp['maximum_sample_abs_error']==r['comparison']['max_abs_error'],
         'NATIVE_B_DETAILED_READBACK')
    keys,parts,coords = structural(verified,ready,year,{x['part']:x for x in comp['part_receipts']})
    fixed_keys = {tuple(x) for x in fixed['sample']}
    fixed_hash = key_digest(fixed_keys)
    fixed_states = dict(Counter(keys[x] for x in fixed_keys))
    need(len(fixed_keys)==1464 and fixed_hash==fixed['sample_key_sha256']==r['scope']['sample_key_sha256']
         and fixed_states==summary['sample_states']==comp['actual_sample_states']==comp['expected_sample_states']
         and key_digest(keys)==r['scope']['full_key_sha256']==verified['full_key_sha256']==fixed['full_key_sha256'],
         'FIXED_B_KEY_SET_OR_SAMPLE_STATES')
    inventory = read(checked(node['execution_scope']))['inventory']
    inv = read(checked(inventory))
    row, = [x for x in inv['rows'] if (x['bucket'],x['year'])==(33,2014)]
    need((row['keys'],row['source_expectation_keys'],row['full_key_sha256'],row['source_expectation_keys_sha256'])
         ==(31720,1464,key_digest(keys),fixed_hash) and row['overlay_keys']==0,'FROZEN_INVENTORY_ROW_DRIFT')
    candidate = {'scope':SCOPE,'formal_keys':31720,'independent_samples':1464,
                 'acceptance':verified['B_receipt'],'inventory':inventory,'receipt':verified['B_receipt'],'native':native,
                 'full_key_sha256':key_digest(keys),'sample_key_sha256':fixed_hash,
                 'all_keys_independent_arithmetic':False,'effects':False}
    formal = [e for line in EVENTS.read_bytes().splitlines() if (e:=json.loads(line)).get('task_id')==SCOPE or SCOPE in (e.get('slots') or [])]
    need(not formal or (len(formal)==1 and formal[0]['evidence']==candidate),'FORMAL_CONCURRENT_RECORD_DIFFERS')
    record = seal(HERE/'CANDIDATE_B_RECORD.json',candidate)
    proof = seal(HERE/'READBACK_33_2014.json',{'status':'PASS_ORIGINAL_RECEIPT_AND_INDEPENDENT_STRUCTURE','scope':SCOPE,
         'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'candidate':record,'outer_exits':outer_exits,
         'joint_result':pin(JOB/'RESULT.json'),'controller_pid':91031,'joint_drain':joint['drain'],
         'scope_formal_at_readback':len(formal),'verified':pin(RUN/'VERIFIED.json'),'ready':verified['ready'],
         'native':native,'B_receipt':verified['B_receipt'],'B_detail':pin(comp_path),'B_summary':summary,
         'fixed_sample':{'control':selected,'reconstructed_keys':1464,'sha256':fixed_hash,'states':fixed_states,
                         'arithmetic_source':'Original B native readback, no formulas rerun'},
         'full_key_sha256':key_digest(keys),'full_unique_keys':len(keys),'parts':parts,'tables_rehashed':len(parts)*len(TABLES),
         'coordinate_count':len(coords),'coordinates':{str(p):v for p,v in coords.items()},'ordinary_and_short_B_references':[33,19],
         'original_market_or_oracle_payload_opened':False,'formal_write':False,'global_lock_opened':False,'reran_compute_or_B':False})
    print(json.dumps(proof,ensure_ascii=False))


if __name__=='__main__':
    main()
