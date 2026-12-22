"""Sign the isolated candidate paths and the original components they call."""
import json
from coordinator import HERE, MANIFEST, SCHEMA
from bind_pair import CONTRACT, MONTHLY, checked, pin, read, seal


def main():
    c = read(CONTRACT)
    sources = {p:pin(HERE/p) for p in ('coordinator.py','month_worker.py','bind_pair.py','synthetic_worker.py','next_entry.py')}
    sources |= {'contract':pin(CONTRACT),'original_supervisor':pin(MONTHLY/'wave17/pair_parent.py'),
                'month_node':c['month']['node'],'month_year':c['month']['year_readset'],'daily_source':c['daily']['launcher'],
                'daily_binding':c['daily']['staging'],'daily_native_control':c['daily']['native_control']}
    sources |= {f'receipt_{k}':v for k,v in c['receipt_code'].items()}
    for ref in sources.values():
        checked(ref)
    print(json.dumps(seal(MANIFEST,{'schema':SCHEMA,'owner':str(HERE),'files':sources,
                                    'authority':'NO_PRODUCTION_WITHOUT_CURRENT_COORDINATOR_ORDER'}),ensure_ascii=False))


if __name__=='__main__':
    main()
