"""Reuse production and comparison; bind versioned independently rebuilt expectations."""
from pathlib import Path
import json,sys
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import entry as original


def replace_ready(mapping,periods,frozen,read):
    original.require(mapping['status']=='VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2' and mapping['effects'] is False,
                     'versioned expectation map stage')
    updated={}
    for period in periods:
        original.require(period in mapping['months'],'unmapped versioned expectation month')
        row=mapping['months'][period]
        prior=frozen['independent_ready'][period]
        original.require(row['original_ready']==prior,'original independent readiness identity drift')
        old=read(prior)['months'][period]
        new=read(row['ready'])
        original.require(new['status']=='INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2' and new['effects'] is False,
                         'versioned expectation readiness status')
        new=new['months'][period]
        for field in ['keys','source_count','native_count','decision_at','expected_key_sha256','c110_tab_key_sha256']:
            original.require(new[field]==old[field], 'versioned expectation sample or clock changed:'+field)
        original.require(new['keys']==2916 and new['source_count']==162 and new['native_count']==18,
                         'versioned expectation exact axes')
        updated[period]=row['ready']
    return frozen|{'independent_ready':updated}


def install():
    previous=original.fiscal_context
    def context(policy,periods,*,execution=False):
        pieces=previous(policy,periods,execution=execution)
        descriptor=policy['adapter_controls']['author_rule_v2_expectations']
        mapping=original.read_ref(descriptor)
        frozen=replace_ready(mapping,periods,pieces[-1],original.read_ref)
        return (*pieces[:-1],frozen)
    original.fiscal_context=context
    return context


def main():
    context=install()
    if sys.argv[1]=='check':
        import check_fiscal
        check_fiscal.fiscal_context=context
        sys.argv=[sys.argv[0],*sys.argv[2:]]
        check_fiscal.main()
    else:original.main()

if __name__=='__main__':main()
