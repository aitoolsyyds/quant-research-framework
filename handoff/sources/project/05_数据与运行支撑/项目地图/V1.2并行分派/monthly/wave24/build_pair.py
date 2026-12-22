"""Create a versioned directly callable paired candidate from the proven Wave23 controller."""
import json

from pair_binding import CONTRACT,DAY,HERE,MONTH,MONTHLY,REAL_LOCK,checked,need,pin,read,seal

SCHEMA = 'MONTH33_2015_DAILY55_2023_PAIR_V1'
BASE = '79ce720722954daa4a4fbc330830be178e296e38d4596b7e9405c79b4c05773b'


def change(body, pairs):
    for old,new in pairs:
        need(body.count(old)==1,'PREVIOUS_EXECUTION_SOURCE_CHANGED '+old)
        body = body.replace(old,new)
    return body


def make_file(name,body):
    p = HERE/name
    compile(body,str(p),'exec')
    if not p.exists():
        with p.open('x') as out:
            out.write(body)
    need(p.read_text()==body,'STAGED_SOURCE_BYTES_CHANGED '+name)
    return pin(p)


def bind_contract():
    exact = read(HERE/'PAIR_START_MATERIAL_LIVE_VERSION.json')
    m = exact['monthly']
    d = exact['daily']
    native = pin(checked(d['launcher']).with_name('installed_plan.exit.json'))
    p = read(native['path'])
    need(p['exit']==0 and p['argv'][-1]=='plan' and read(checked(p['stdout']))['dry_run'], 'DAILY55_NATIVE_PREVIEW_PIN')
    caps = exact['combined_declared_caps']
    contract = {'pair':[DAY,MONTH],'real_shared_lock_path':str(REAL_LOCK),
                'month':m|{'native_plan':read(HERE/'MONTH_CONTROL.json')['native_empty_plan']},
                'daily':d|{'installed_native_plan':native},'installed':exact['installed'],
                'resource_group':{'rss':caps['compute_rss'],'threads':caps['threads'],'disk_reserve':caps['disk_reserve'],
                                  'output_bytes':caps['output_bytes']},
                'receipt_code':read(HERE/'MONTH_CONTROL.json')['receipt_code'],'material':pin(HERE/'PAIR_START_MATERIAL_LIVE_VERSION.json'),
                'read_only_input_admission':pin(HERE/'INPUT_AND_NATIVE_ADMISSION.json'),
                'no_production_order_issued_here':True}
    if CONTRACT.exists():
        need(read(CONTRACT)==contract,'EXISTING_PAIR_CONTROL_DRIFT')
        return pin(CONTRACT),contract
    return seal(CONTRACT,contract),contract


def main():
    base = pin(MONTHLY/'wave23/RELEASE.json')
    need(base['sha256']==BASE,'EXACT_PREVIOUS_PAIR_PRODUCTION_VERSION_REQUIRED')
    refs = read(checked(base))['files']
    ref,c = bind_contract()
    src = checked(refs['coordinator']).read_text()
    src = change(src,[('One bounded lease owner for 43/2014 and the original Daily54 inherited entry.',
                       'One bounded lease owner for 33/2015 and the original Daily55 inherited entry.'),
        ('from admission import validate_live','from queue_gate import STD, daily_module, facts, validate_live'),
        ('MONTH43_2014_DAILY54_2023_PAIR_V2_SCHEDULING_ONLY',SCHEMA),
        ('RUN_MONTH43_2014_AND_DAILY54_2023_AFTER_VERIFIED_RELEASE','RUN_MONTH33_2015_AND_DAILY55_2023_AFTER_VERIFIED_RELEASE'),
        ("older = MONTHLY/'wave21'/MONTH","older = MONTHLY/'wave22'/MONTH"),
        ("daily = load('_daily53_exact_entry',checked(c['daily']['launcher']))","daily = daily_module(c['daily']['launcher'])"),
        ("day = load('_daily53_original_precheck',checked(c['daily']['launcher']))","day = daily_module(c['daily']['launcher'])"),
        ('FISCAL_TERMINAL_OR_STOP','STD5_FOUR_DAY_TERMINAL_OR_STOP'),
        ("'fiscal_native_terminal_visible':FISCAL.is_file()","'predecessor_readback':facts(read(STD/'MODERATOR_PREDECESSOR_RELEASE.json')['lock'],\n                                                                                 identity,observed_openers(REAL_LOCK))"),
        ('from pair_parent import SIGNALS, drain, journal_launch, load, now, runtime, wait_all',
         'from pair_parent import SIGNALS, drain, journal_launch, load, now, observed_openers, runtime, wait_all')])
    month = change(checked(refs['month_worker']).read_text(), [('released 43/2014 pair branch','released 33/2015 pair branch'),
                   ("'SCOPE':MONTH,'YEAR':2014,'BUCKET':43","'SCOPE':MONTH,'YEAR':2015,'BUCKET':33")])
    synth = change(checked(refs['synthetic_worker']).read_text(),[('WAVE22_TEST','WAVE24_TEST')])
    tests = change(checked(refs['tests']).read_text(),[('WAVE22_TEST','WAVE24_TEST')])
    files = {'coordinator':make_file('coordinator.py',src),'month_worker':make_file('month_worker.py',month),
             'synthetic_worker':make_file('synthetic_worker.py',synth),'tests':make_file('test_pair.py',tests),
             'contract':ref,'binder':pin(HERE/'pair_binding.py'),'queue_gate':pin(HERE/'queue_gate.py'),'prior_release':base,
             'month_node':c['month']['node'],'month_year':c['month']['year_readset'],'daily_launcher':c['daily']['launcher'],
             'daily_staging':c['daily']['staging'],'daily_empty_plan':c['daily']['installed_native_plan']}
    for proof in files.values():
        checked(proof)
    out = seal(HERE/'RELEASE.json',{'schema':SCHEMA,'owner':str(HERE),'files':files,
                   'authority':'CURRENT_SIGNED_JOINT_ORDER_WITH_REAL_PRIOR_PAIR_AND_STD5_FOUR_DAY_RELEASES',
                   'full_year_STD5_revalidated':False,'production_order_issued':False})
    print(json.dumps(out,ensure_ascii=False))


if __name__=='__main__':
    main()
