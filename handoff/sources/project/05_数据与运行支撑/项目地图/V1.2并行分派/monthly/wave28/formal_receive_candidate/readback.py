"""Read the original 36/2016 terminal and independently close its artifact set."""
import ast
from collections import Counter
from datetime import datetime
from hashlib import sha256
import gzip
import io
import math
import re
import struct
import importlib.util
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
MONTHLY = WAVE.parent
SCOPE = 'month61.36.2016'
RUN = WAVE/SCOPE
OUT = RUN/'runs'/SCOPE
STATE = RUN/'native_state/attempts'/SCOPE
JOB = WAVE/'controller_runs/moderator_after_fiscal201812_201901'
PARENT, MONTH_WRAPPER, NATIVE_COMPUTE, NATIVE_B = 2121, 2162, 2171, 5073
YEAR = 2016
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import REAL_LOCK, checked, need, pin, read, seal

sys.path.insert(0,str(MONTHLY/'wave2'))
from finalize import exit_readback
from resume_monthly import EVENTS, PIPE

KEYS, SAMPLES, PARTS = 24949,1464,14
ORACLE = PIPE.parent/'Goal接手推进_2026-12-03/month61_remaining_preparation/bucket_36/expected_v1/expected_rows.jsonl.gz'
ORACLE_SHA = 'cfb5fe6e09006237d65726f91647e171367ec6bb190aada019fc7d7571efb8d8'
YEAR_ROW = re.compile(rb'"key"\s*:\s*\[\s*"2016[0-9]{2}"\s*,')
PAYLOADS = {'.parquet','.zip','.gz','.arrow','.feather','.sqlite','.sqlite3','.db','.zst','.npz'}


def audit(event,args):
    if event!='open' or isinstance(args[0],int):
        return
    p = Path(os.fsdecode(args[0])).resolve()
    need(p!=REAL_LOCK and not (p.name=='export.lock' and not p.is_relative_to(HERE)),'NO_PRODUCTION_LOCK_OPEN')
    if args[2] & (os.O_RDWR|os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
        need(p.is_relative_to(HERE) or p==Path('/dev/null'),'READBACK_OUTSIDE_OBSERVER_DESTINATION')
    if p.suffix.lower() in PAYLOADS:
        need(p.is_relative_to(OUT) or p==ORACLE,'READBACK_BINARY_OUTSIDE_FINISHED_MONTH_OR_APPROVED_ORACLE')


def decode_structural(report, ready, year, bparts):
    """Reuse Wave21's tested facts/dictionary reconstruction with this frozen annual cardinality."""
    path = MONTHLY/'wave21/readback_33_2014.py'
    spec = importlib.util.spec_from_file_location('_reused_month61_structure_decoder',path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    source = path.read_text()
    function, = [node for node in ast.parse(source).body if isinstance(node,ast.FunctionDef) and node.name=='structural']
    body = ast.get_source_segment(source,function)
    substitutions = [
        ('len(parts)==18','len(parts)==EXPECTED_PARTS'),
        ('len(all_keys)==31720','len(all_keys)==EXPECTED_KEYS'),
        ("row['period']//100==2014","row['period']//100==EXPECTED_YEAR"),
        ('reconstructed[key] = state',"reconstructed[key] = (state, row['raw_bits'])"),
        ('Counter(reconstructed.values())','Counter(v[0] for v in reconstructed.values())'),
    ]
    for original, replacement in substitutions:
        need(body.count(original)==1,'ORIGINAL_READBACK_DECODER_CHANGED')
        body = body.replace(original,replacement,1)
    values = vars(module)|{'PRODUCT':OUT,'EXPECTED_PARTS':PARTS,'EXPECTED_KEYS':KEYS,'EXPECTED_YEAR':YEAR}
    exec(compile(body,str(path),'exec'),values)
    return (*values['structural'](report,ready,year,bparts),module.key_digest,pin(path))


def decode_double(bits):
    return struct.unpack('>d',int(bits).to_bytes(8,'big'))[0]


def compare_samples(keys, sample, permit, abs_tolerance, rel_tolerance):
    ref = permit[str(ORACLE)]
    blob = ORACLE.read_bytes()
    need(len(blob)==ref['bytes'] and sha256(blob).hexdigest()==ref['sha256']==ORACLE_SHA,
         'EXACT_FROZEN_NUMERIC_PAYLOAD_PIN')
    found = {}
    with gzip.GzipFile(fileobj=io.BytesIO(blob)) as packed:
        for line in packed:
            if not YEAR_ROW.search(line):
                continue
            row = json.loads(line)
            key = tuple(row['key'])
            need(key in sample and key not in found and row['raw_kind']=='float64','EXACT_FROZEN_YEAR_KEYS')
            expected_state = row['state']
            state, actual_bits = keys[key]
            need(state==expected_state,'FROZEN_SAMPLE_STATE_DRIFT')
            expected_bits = row['raw_float64_bits']
            if state=='FINITE':
                expected_double = decode_double(int(expected_bits,16))
                actual_double = decode_double(actual_bits)
                need(expected_double==row['raw_value'] and math.isfinite(expected_double)
                     and math.isfinite(actual_double)
                     and math.isclose(expected_double,actual_double,abs_tol=abs_tolerance,rel_tol=rel_tolerance),
                     'FIXED_NUMERIC_SAMPLE_DIFFERENCE '+str(key))
                delta = abs(actual_double-expected_double)
            else:
                need(actual_bits is expected_bits is row['raw_value'] is None,'NONFINITE_SAMPLE_HAS_RAW_VALUE')
                delta = None
            found[key] = {'key':key,'state':state,'expected_bits':expected_bits,
                          'output_bits':f'{actual_bits:016x}' if actual_bits is not None else None,
                          'abs_error':delta}
    need(found.keys()==sample,'FROZEN_PAYLOAD_SAMPLE_SET_DRIFT')
    rows = [found[key] for key in sorted(sample)]
    finite = [r for r in rows if r['state']=='FINITE']
    exact = sum(int(r['expected_bits'],16)==int(r['output_bits'],16) for r in finite)
    return {'oracle':ref,'checked':len(found),'zero_differences':True,
            'finite_exact_bit_matches':exact,'finite_within_tolerance_only':len(finite)-exact,
            'maximum_absolute_error':max(r['abs_error'] for r in finite),'rows':rows}


def observe_phases(verified,node,lease,b_io):
    actual = {}
    resources = {}
    inherited = {k:lease[k] for k in ('device','inode','fd')}
    for phase,field,key,cap in (('compute','native_compute','command','work_resource'),('check','native_B','check_command','check_resource')):
        folder = STATE/f'{phase}-001'
        path = folder/'exit.json'
        phase_receipt = exit_readback(path,node,key)
        raw = read(path)
        launched = read(folder/'worker_launched.json')
        adapter = read(folder/'adapter_launched.json')
        expected = NATIVE_COMPUTE if phase=='compute' else NATIVE_B
        supervisor = 2168 if phase=='compute' else 5071
        ceiling = node[cap]
        need(phase_receipt==verified[field] and phase_receipt['adapter_pid']==expected
             and raw['phase']==phase and raw['attempt']==1 and raw['mode']=='fresh' and raw['reconciled_orphan'] is False
             and phase_receipt['exit_code']==phase_receipt['supervisor_exit']==0
             and launched['production_lease']==adapter['production_lease']==inherited
             and 0<phase_receipt['seconds']<=node['task']['timeout_seconds']
             and 0<phase_receipt['peak_group_rss_sampled']<=ceiling['rss_bytes']
             and raw['log_discarded_bytes']==0,'MONTH_PHASE_TERMINAL_FD_OR_RESOURCES '+phase)
        need(phase_receipt['supervisor_pid']==launched['pid']==supervisor,'ORIGINAL_SUPERVISOR_IDENTITY_CHANGED')
        if phase=='check':
            need(b_io['pid']==expected,'ORIGINAL_B_READER_IDENTITY_CHANGED')
        actual[phase] = {'exit':pin(path),'pid':expected,'wall_seconds':phase_receipt['seconds']}
        resources[phase] = {'actual_worker_and_adapter_rss_sampled':phase_receipt['peak_group_rss_sampled'],
             'declared':ceiling,'declared_seconds':node['task']['timeout_seconds'],'wall_seconds':phase_receipt['seconds'],
             'worker_and_adapter_lease':inherited,'supervisor_pid':phase_receipt['supervisor_pid']}
    return actual,resources


def joint_readback():
    pair = read(JOB/'RESULT.json')
    lease = read(checked(pair['acquisition']))
    req = read(JOB/'REQUEST.json')
    slot = read(JOB/'JOINT_SLOT.json')
    dispatch = read(JOB/'MONTH_DISPATCH.json')
    private = read(JOB/'MONTH_PRIVATE_LOCK.json')
    need(lease['pid']==req['pid']==slot['controller_pid']==dispatch['controller_pid']==PARENT
         and lease['lock']==str(REAL_LOCK) and lease['inode']==103179891 and lease['fd']==3
         and slot['shared_lock']=={'path':lease['lock'],'device':lease['device'],'inode':lease['inode']}
         and dispatch['acquisition']==pair['acquisition'] and dispatch['joint_slot']==pin(JOB/'JOINT_SLOT.json')
         and slot['request']==pin(JOB/'REQUEST.json') and checked(slot['release'])==WAVE/'RELEASE.json'
         and (JOB/'JOINT_SLOT.sha256').read_text().strip()==dispatch['joint_slot']['sha256'], 'SIGNED_REQUEST_AND_SHARED_LEASE')
    need(private['pid']==MONTH_WRAPPER and private['fd']==4 and private['shared_fd']==lease['fd']
         and private['inode']!=lease['inode'] and private['shared_inode']==lease['inode']
         and req['identity']==slot['controller_identity']==dispatch['controller_identity']
         and private['device']==lease['device'],'PRIVATE_LEASE_OR_PARENT_IDENTITY')
    need(pair['status']=='PASS_PAIR' and pair['shared_fd_closed'] and not pair['explicit_unlock']
         and pair['drain']['all_other_openers_gone'] and not pair['drain']['other_openers'] and not pair['formal_write'] and pair['production'] and not pair['problems'],
         'ORIGINAL_PAIR_RELEASE_NOT_PROVEN')
    waits = {}
    for role,pid in [('month',MONTH_WRAPPER),('daily',2135)]:
        path = JOB/f'{role}.exit.json'
        e = read(path); launch = read(checked(e['launch']))
        need(e==pair['waits'][role] and e['source']=='OWN_SUBPROCESS_WAIT' and e['pid']==launch['pid']==pid
             and launch['parent']==PARENT and launch['inherited_fd']==lease['fd']
             and e['native_exit']==0 and e['interruption'] is None and not e.get('terminal_evidence_error')
             and datetime.fromisoformat(lease['at'])<=datetime.fromisoformat(e['at'])<=datetime.fromisoformat(pair['drain']['at']),
             'TRUE_ORIGINAL_PHASE_WAIT '+role)
        checked(e['stdout']); checked(e['stderr'])
        waits[role] = pin(path)
    need(checked(pair['business']['month']['result'])==RUN/'VERIFIED.json','ORIGINAL_MONTH_FINAL_RECORD')
    outer = WAVE/'controller_dispatch/moderator_after_fiscal201812_201901'
    parent_path = JOB/'WAIT.json'
    parent = read(parent_path)
    launch_ref = pin(outer/'JOINT_LAUNCH.json')
    launched = read(checked(launch_ref))
    need(parent['source']=='ACTUAL_PARENT_WAIT' and parent['pid']==launched['pid']==PARENT
         and parent['native_exit']==0 and parent['controller_result']==pin(JOB/'RESULT.json')
         and launched['command'][3]==str(WAVE/'coordinator.py') and launched['command'][4]=='real'
         and launched['command'][6]==slot['release']['sha256'] and launched['command'][8]==JOB.name
         and checked(parent['stdout'])==outer/'joint.stdout' and checked(parent['stderr'])==outer/'joint.stderr'
         and datetime.fromisoformat(pair['drain']['at'])<=datetime.fromisoformat(parent['at']),
         'ACTUAL_JOINT_PARENT_WAIT_AND_DRAIN')
    release_ref = pin(outer/'JOINT_SAME_LOCK_RELEASE.json')
    probe = read(checked(release_ref))
    need(probe['source']=='EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE'
         and probe['native_parent_wait']==pin(parent_path) and probe['acquired'] and probe['closed']
         and {k:probe[k] for k in ('path','device','inode')}==slot['shared_lock']
         and datetime.fromisoformat(parent['at'])<=datetime.fromisoformat(probe['acquired_at'])<=datetime.fromisoformat(probe['closed_at']),
         'ACTUAL_INDEPENDENT_SAME_INODE_REACQUIRE_AND_CLOSE')
    fiscal = dispatch['queue_clearance']['fiscal']
    fiscal_wait = read(checked(fiscal['parent_wait']))
    fiscal_acceptance = read(checked(launched['formal_fiscal_acceptance']))
    need(fiscal['scope']=='fiscal162.201812.201901' and fiscal_wait['native_exit']==0
         and fiscal_wait['pid']!=PARENT and fiscal_acceptance['task']==fiscal['scope'],'SEPARATE_FISCAL_PREDECESSOR_SCOPE')
    checked(fiscal['lock_release'])
    need(fiscal['formal_receipt']==launched['formal_fiscal_acceptance'],'ACTUAL_WAVE17_FISCAL_PREDECESSOR_PIN')
    return pair,waits,lease,private,pin(parent_path),launch_ref,fiscal,release_ref


def main():
    sys.addaudithook(audit)
    destination = Path(sys.argv[1]).resolve() if len(sys.argv)==2 else HERE
    need(len(sys.argv)<=2 and (destination==HERE or destination.parent==HERE),'INVALID_READBACK_DESTINATION')
    if destination!=HERE:
        destination.mkdir()
    pair,waits,lease,private,parent_wait,parent_launch,fiscal,same_inode_release = joint_readback()
    bound = read(checked(read(JOB/'REQUEST.json')['contract']))['month']
    year = read(checked(bound['year_readset'])); node = read(checked(bound['node']))
    verified = read(RUN/'VERIFIED.json')
    ready = read(checked(verified['ready'])); receipt = read(checked(verified['B_receipt']))
    ready_io = ready['input_io']
    vals = (receipt['task_id'],verified['scope'],ready['scope'],year['scope'],node['task']['id'])
    need(all(v==SCOPE for v in vals) and receipt['task_identity']==ready['task_identity']==node['identity']==bound['identity']
         and verified['status']=='PASS' and not verified['formal_write'] and ready_io['pid']==NATIVE_COMPUTE
         and ready_io['counts']['new_keys']==KEYS and not ready_io['original_quote_opens'] and not ready['effects']
         and not receipt['scope']['efficacy_authorized'],'ORIGINAL_MONTH_AND_BUCKET_BINDINGS')
    b_io = read(checked(verified['B_report']))
    actual,resources = observe_phases(verified,node,lease,b_io)
    summary = verified['B_summary']
    cpath = STATE/'check-001/independent_comparison/comparison_2016.json'
    comp = read(cpath)
    original_b_readset = STATE/'check-001/month61_readset.json'
    b_readset = read(original_b_readset)
    permitted = {r['path']:r for r in year['B_payloads']}
    want = {e['path']:e|{'opens':1,'role':role} for source,role in (('expected_files','current_payload'),('actual_files','current_payload'),
                ('actual_commits','control')) for e in b_readset[source]}
    recorded = b_io['real_output_and_oracle_read_events']
    need(b_io['readset_sha256']==pin(original_b_readset)['sha256']==receipt['scope']['readset_sha256']
         and {e['path']:e for e in b_readset['expected_files']}==permitted and len(permitted)==6
         and len(recorded)==len(want) and {e['path']:e for e in recorded}==want
         and all(Path(e['path']).is_relative_to(OUT) for source in ('actual_files','actual_commits') for e in b_readset[source])
         and not any(b_io[k] for k in ('raw_market_opens','A73_quote_payload_opens','not_released_results_opened','labels_or_effects')),
         'ORIGINAL_B_READSET_OR_SCOPE_ACCOUNTING')
    counted = {'structure':{'mode':'full','checked':KEYS,'expected':KEYS,'differences':0},
               'numeric':{'mode':'prespecified_sample','checked':SAMPLES,'expected':SAMPLES,'differences':0}}
    need(receipt['observed']['counts']==counted and receipt['status']=='passed' and receipt['complete'] and receipt['comparison']['passed']
         and (receipt['comparison']['abs'],receipt['comparison']['rel'])==(1e-12,1e-10)
         and summary==b_io['years']['2016'] and summary['result_sha256']==pin(cpath)['sha256']
         and comp['producer_pid']==NATIVE_COMPUTE and not comp['structural_differences'] and not comp['independent_sample_differences']
         and summary['differences']==comp['difference_counts']=={'structure':0,'sample':0}
         and summary['max_abs_error']==comp['maximum_sample_abs_error']==receipt['comparison']['max_abs_error'],
         'ORIGINAL_B_NUMERIC_SCOPE_OR_SUMMARY')
    pins = {r['path']:r for r in receipt['observed']['pins']}
    need(len(pins)==len(receipt['observed']['pins']) and len(receipt['artifacts'])==PARTS+1 and all(
        x=={k:pins[x['path']][k] for k in ('path','sha256')} for x in receipt['artifacts']) and all(
        pins[x['path']]==x for x in (verified['ready'],actual['compute']['exit'],verified['B_report'])),
        'B_ORIGINAL_ARTIFACTS_AND_NATIVE_COMPUTE_LINEAGE')
    need(len(pins)==29,'EXACT_B_PIN_COUNT')
    for r in pins.values():
        checked(r)
    keys,parts,coordinates,digest,decoder = decode_structural(verified,ready,year,{p['part']:p for p in comp['part_receipts']})
    expect = read(checked(year['frozen_B_expected']))
    sel, = [r for r in expect['files'] if Path(r['path']).name=='prespecified_scope.json']
    fixed = read(checked(sel))['years']['2016']
    sample = {tuple(k) for k in fixed['sample']}
    state = dict(Counter(keys[x][0] for x in sample))
    need(len(sample)==SAMPLES and digest(sample)==fixed['sample_key_sha256']==receipt['scope']['sample_key_sha256']
         and state==summary['sample_states']==comp['actual_sample_states']==comp['expected_sample_states']
         and digest(keys)==fixed['full_key_sha256']==receipt['scope']['full_key_sha256']==verified['full_key_sha256'],
         'INDEPENDENT_FIXED_SAMPLE_OR_FULL_KEY_HASH')
    inventory = read(checked(node['execution_scope']))['inventory']
    row, = [x for x in read(checked(inventory))['rows'] if (x['bucket'],x['year'])==(36,2016)]
    need((row['keys'],row['source_expectation_keys'],row['full_key_sha256'],row['source_expectation_keys_sha256'])==
         (KEYS,SAMPLES,digest(keys),digest(sample)) and row['overlay_keys']==0,'FORMAL_FROZEN_INVENTORY')
    size = sum(p.stat().st_size for p in OUT.rglob('*') if p.is_file())
    need(size<=node['work_resource']['output_bytes'] and ready_io['peak_rss_bytes']<=node['work_resource']['rss_bytes']
         and b_io['peak_rss_bytes']<=node['check_resource']['rss_bytes'],'ORIGINAL_SCOPE_OUTPUT_OR_SELF_RSS_EXCEEDED')
    numeric = compare_samples(keys,sample,permitted,receipt['comparison']['abs'],receipt['comparison']['rel'])
    need(numeric['maximum_absolute_error']==summary['max_abs_error'],'INDEPENDENT_MAX_ERROR_DIFFERS_FROM_NATIVE_B')
    sample_values = seal(destination/'FIXED_NUMERIC_READBACK.json',numeric)
    candidate = {'scope':SCOPE,'formal_keys':KEYS,'independent_samples':SAMPLES,'acceptance':verified['B_receipt'],
                 'inventory':inventory,'receipt':verified['B_receipt'],'native':actual,'full_key_sha256':digest(keys),
                 'sample_key_sha256':digest(sample),'all_keys_independent_arithmetic':False,'effects':False}
    formal = [e for line in EVENTS.read_bytes().splitlines() if (e:=json.loads(line)).get('task_id')==SCOPE or SCOPE in (e.get('slots') or [])]
    need(not formal or (len(formal)==1 and formal[0]['evidence']==candidate),'FORMAL_CONCURRENT_RECORD_DIFFERS')
    record = seal(destination/'CANDIDATE_B_RECORD.json',candidate)
    report = seal(destination/'INDEPENDENT_READBACK.json',{'status':'PASS_NATIVE_RECEIPTS_AND_RECONSTRUCTED_OUTPUTS','scope':SCOPE,
        'candidate':record,'outer':waits,'native':actual,'joint':pin(JOB/'RESULT.json'),'signed_slot':pin(JOB/'JOINT_SLOT.json'),
        'joint_parent_wait':parent_wait,'joint_parent_launch':parent_launch,
        'fiscal_predecessor':fiscal,'original_same_inode_release':same_inode_release,'original_parent_pid':PARENT,'original_compute_supervisor_pid':2168,
        'parent_identity':read(JOB/'REQUEST.json')['identity'],'shared_description_closed':pair['shared_fd_closed'],
        'global_lock':pair['acquisition'],'private_lock':pin(JOB/'MONTH_PRIVATE_LOCK.json'),'drain':pair['drain'],
        'live_process_sampling_performed':False,'observer_opened_production_lock':False,
        'month_output_bytes':size,'monthly_phase_resources':resources,'producer_self_rss':ready_io['peak_rss_bytes'],
        'B_self_rss':b_io['peak_rss_bytes'],'actual_combined_live_peak_claimed':False,
        'partitions':parts,'part_table_count':sum(len(p['members']) for p in parts.values()),'coordinates':{str(k):v for k,v in coordinates.items()},
        'ready':verified['ready'],'B_receipt':verified['B_receipt'],'B_detail':pin(cpath),'B_summary':summary,
        'fixed_selection':sel,'full_unique_keys':len(keys),'full_key_sha256':digest(keys),'sample_key_sha256':digest(sample),
        'fixed_sample_states_verified_from_output':state,'B_native_io_readset':pin(original_b_readset),
        'B_native_io_event_count':len(recorded),'B_exact_expected_files_count':len(permitted),'reused_decoder':decoder,
        'current_formal_match_count':len(formal),'raw_market_payloads_opened':False,
        'independent_numeric_readback':sample_values,'exact_frozen_B_numeric_payload_only':permitted[str(ORACLE)],
        'computation_or_B_rerun':False,'formal_write':False})
    print(json.dumps(report,ensure_ascii=False))


if __name__=='__main__':
    main()
