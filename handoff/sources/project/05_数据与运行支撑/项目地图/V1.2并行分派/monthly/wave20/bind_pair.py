"""Bind the next two scopes in a new owner without opening the shared lease or market bodies."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY, REAL_LOCK, ROOT, checked, need, pin, read, seal

MONTH = 'month61.33.2014'
DAY = 'other39-daily6.53.2023'
MONTH_OWNER = HERE/MONTH
DAILY_OWNER = ROOT/'因子研究与量化选股/V1.2全量验收/daily6_wave9_53_2023_run_001'
OLD = MONTHLY/'wave19'
DAILY = LANES/'daily6/wave10'
RECEIPTS_V2 = OLD/'installed/month-daily-pair-receipt-v2/RELEASE.json'
FISCAL = LANES/'fiscal/wave12/observer/FINAL_VERIFICATION.json'
CONTRACT = HERE/'PAIR_CONTRACT.json'


def disjoint(one, two):
    return one.resolve()==one and two.resolve()==two and not one.is_relative_to(two) and not two.is_relative_to(one)


def main():
    original_ref = pin(OLD/'NEXT_SCOPE.json')
    need(original_ref['sha256']=='7280c70e0df5dd44e2f7c6aa71d0b4dae4abd81f14bdf0b199e15b8a3ee8276b','MONTH_CONTROL_SHA')
    old = read(checked(original_ref))
    old_node = read(checked(old['node']))
    year_file = checked(old['year_readset'])
    year = read(year_file)
    day_ref = pin(DAILY/'START_CANDIDATE.json')
    daily = read(checked(day_ref))
    verify_pins = [daily[k] for k in ('launcher','wave9_native_replay','wave9_preflight','original_prepare_source','recovery_source')]
    verify_pins += [daily['installed'][k] for k in ('entry','manifest','scheduler')]
    for ref in verify_pins:
        checked(ref)
    previous_release = pin(RECEIPTS_V2)
    need(previous_release['sha256']=='02913d6625c06fb7add6cd95a041394b7141b94f8aeb4e64d9b8f46cad4320eb','RECEIPT_RELEASE_SHA')
    previous = read(checked(previous_release))
    verifier = previous['source']['month_worker']
    readback = previous['source']['frozen_month_verify']
    checked(verifier)
    checked(readback)
    need((old['scope'],year['scope'],old_node['identity'])==(MONTH,MONTH,old['native_task_identity'])
         and old['structure_keys']==31720 and old['frozen_B']['sample_keys']==1464 and len(year['expected_parts'])==18,
         'MONTH_FROZEN_SCOPE')
    need((daily['scope'],daily['keys'],daily['B_samples'],daily['shared_lock_path'],daily['board'])
         ==(DAY,74466,72,str(REAL_LOCK),str(DAILY_OWNER)) and daily['installed']==previous['installed']
         and Path(daily['native_state'])==DAILY_OWNER/'state' and Path(daily['output'])==DAILY_OWNER/'outputs/real_first'
         and Path(daily['private_scheduler_lock'])==DAILY_OWNER/'state/scheduler.lock', 'DAILY_FROZEN_SCOPE')
    monthly_lock = Path(old['chosen_ownership']['legacy_bucket_lease'])
    need(disjoint(MONTH_OWNER,DAILY_OWNER) and disjoint(monthly_lock,Path(daily['private_scheduler_lock']))
         and disjoint(monthly_lock,REAL_LOCK) and disjoint(Path(daily['private_scheduler_lock']),REAL_LOCK)
         and monthly_lock.is_file() and disjoint(Path(old['owner']),MONTH_OWNER)
         and not MONTH_OWNER.exists() and not DAILY_OWNER.exists(), 'LANE_OWNER_OR_LEASE_PATH')
    MONTH_OWNER.mkdir()
    adapter = HERE/'next_entry.py'
    with adapter.open('xb') as out:
        out.write(checked(old['sources']['entry']).read_bytes())
    copied_year = MONTH_OWNER/'YEAR_READSET.json'
    with copied_year.open('xb') as out:
        out.write(year_file.read_bytes())
    need(pin(copied_year)['sha256']==old['year_readset']['sha256'] and pin(adapter)['sha256']==old['sources']['entry']['sha256'],
         'ANNUAL_VERSION_COPY_DRIFT')
    product = MONTH_OWNER/'runs'/MONTH
    task = old_node['task'] | {'cwd':str(MONTH_OWNER),'outputs':[str(product)]}
    for field, phase in (('command','compute'),('check_command','check')):
        task[field] = task[field][:3]+[str(adapter),str(MONTH_OWNER),phase,MONTH]
    binding = old_node['isolated_binding'] | {'task':task,'adapter':pin(adapter),'year_readset':pin(copied_year)}
    scheduler = checked(daily['installed']['scheduler'])
    sys.path.insert(0,str(scheduler.parent))
    from contracts import digest
    node = seal(MONTH_OWNER/f'{MONTH}.native_plan.json',old_node | {'task':task,'isolated_binding':binding,'identity':digest(binding)})
    contract = {'pair':[DAY,MONTH],'installed':daily['installed'],'lock':str(REAL_LOCK),
                'month':{'scope':MONTH,'owner':str(MONTH_OWNER),'state':str(MONTH_OWNER/'native_state'),
                         'output':str(product),'private_lock':str(monthly_lock),'node':node,'year_readset':pin(copied_year),
                         'identity':digest(binding),'keys':31720,'samples':1464,'source':original_ref},
                'daily':{'scope':DAY,'owner':str(DAILY_OWNER),'state':daily['native_state'],'output':daily['output'],
                         'private_lock':daily['private_scheduler_lock'],'keys':74466,'samples':72,'staging':day_ref,
                         'launcher':daily['launcher'],'native_control':daily['wave9_native_replay']},
                'receipt_code':{'release':previous_release,'worker':verifier,'frozen_verify':readback},
                'cumulative_caps':{'rss':3*(1<<30),'threads':4,'outputs':2*(64<<20),'disk_reserve':8*(1<<30)},
                'required_fiscal_terminal_path':str(FISCAL),'fiscal_terminal_observed':FISCAL.is_file(),
                'state':'CANDIDATE_NO_SLOT','production_started':False,'formal_effects':False,'real_lock_opened':False}
    print(json.dumps(seal(CONTRACT,contract),ensure_ascii=False))


if __name__=='__main__':
    main()
