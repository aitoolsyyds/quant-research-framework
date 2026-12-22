"""Bind previously counted exact controller receipts without modifying them."""
import json
from pathlib import Path
from monitor_wave import HERE, CTL, SLOTS, read, require, save

def main():
    existing={x['controller_receipt']['path']
              for x in (json.loads(p.read_bytes()) for p in HERE.glob('root_accepted_*.json'))}
    used={s for x in (json.loads(p.read_bytes()) for p in HERE.glob('root_accepted_*.json')) for s in x['scope']}
    for p in sorted(CTL.glob('A106_B118月度61*中控限定验收_v1.json')):
        if str(p) in existing:
            continue
        doc,ref=read(p)
        scope=set(doc['jobs'])
        require(doc['status']=='ACCEPTED_COMPLETE_YEAR_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC_ONLY'
                and doc['effects'] is False and scope<=set(SLOTS) and not scope&used,
                'NONOVERLAPPING_ROOT_RECEIPT')
        local=[]
        for s in sorted(scope):
            current,_=read(HERE/f'{s}_checked.json')
            item=doc['jobs'][s]
            require(current['status']=='VERIFIED' and current['result']==item['comparison']
                 and current['full_keys']==item['keys'] and current['sample_keys']==item['samples'],
                 'LOCAL_AND_CONTROLLER_SAME_PIN')
            local.append(current)
        require(sum(x['full_keys'] for x in local)==doc['keys'] and sum(x['sample_keys'] for x in local)==doc['samples'],
                'ACCEPTED_SCOPE_TOTAL')
        new=save(f"root_accepted_{ref['sha256'][:16]}.json",dict(status='ROOT_ACCEPTANCE_ALREADY_COUNTED',
               controller_receipt=ref,scope=sorted(scope),keys=doc['keys'],samples=doc['samples'],
               excluded_from_new_root_count=True))
        used.update(scope)
        print(new['path'])

if __name__=='__main__':
    main()
