"""D81 metadata-only guard and caller-owned roster regression."""
from copy import deepcopy
import json
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

import numpy as np

import history_provider as actual
from prepare_provider import BoundReader, D79, H, base_members, check_adopted_dependencies, collect


def attach(path,raw,name):
    obj=ModuleType(name)
    obj.__file__=str(path)
    exec(compile(raw,str(path),'exec'),obj.__dict__)
    return obj


def expect(f,err):
    try:
        f()
    except ValueError as e:
        assert str(e)==err,(str(e),err)
    else:
        raise AssertionError(err)


def main():
    m=base_members()
    reader=BoundReader(dict(control_bytes=16<<20,prepared_bytes=0))
    plan=json.loads(reader.read(m['provider_plan.json']))
    d66,d73=check_adopted_dependencies(plan,reader)
    names=['REAL_PINNED_D66_D73_RECEIPT_SCHEMA_AND_STATUS']
    index=json.loads(reader.read(plan['D66_index']))
    assert index['origin']=='REAL_NATIVE_PREPARED_QUALIFICATION_ONLY' and index['exact_native_axis_count']==21052
    assert len(index['dates'])==d66['dates']==109 and index['actual_published_at'] is index['actual_available_at'] is None
    assert index['formula_calls']==0 and index['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
    days={r['date']:r for r in index['dates']}
    for n in plan['nodes']:
        a=n['node']
        dates=days[a['date_key']]
        assert sum(dates['counts'].values())==21052
        assert [e for e in dates['nodes'] if e['key']==a['key']]==[
            dict(key=a['key'],policy=a['policy'],known_at=a['known_at_model'])]
    assert len(plan['nodes'])==69 and d73['parts']==len(plan['ordered_tape_parts'])==177
    assert d73['retained_unique_ordinals']==sum(e['rows'] for e in plan['ordered_tape_parts'].values())
    names.append('D66_NODE_INDEX_AND_D73_TAPE_METADATA_SCOPE')
    t=dict(plan)
    t['D66_acceptance']=dict(plan['D66_acceptance'],sha256='0'*64)
    expect(lambda:check_adopted_dependencies(t,BoundReader(reader.caps)),'PREPARED_READ_OR_CONTENT_PIN')
    names.append('WRONG_PIN_REFUSED_BEFORE_PREPARED')

    def altered(d1,d2):
        class Controls:
            def read(self,pin):
                assert pin in (plan['D66_acceptance'],plan['D73_acceptance'])
                return json.dumps(d1 if pin==plan['D66_acceptance'] else d2).encode()
        return Controls()

    expect(lambda:check_adopted_dependencies(plan,altered(dict(d66,status='D66_INVENTED'),d73)),
        'ADOPTED_PREPARED_DEPENDENCIES')
    expect(lambda:check_adopted_dependencies(plan,altered(d66,dict(d73,status='D73_PLAN_ONLY'))),
        'ADOPTED_PREPARED_DEPENDENCIES')
    names.append('WRONG_D66_OR_D73_STATUS_REFUSED')
    expect(lambda:check_adopted_dependencies(plan,altered(dict(d66,all109_independent_rule_reimplementation=True),d73)),
        'D66_ACCEPTANCE_SCOPE')
    expect(lambda:check_adopted_dependencies(plan,altered(d66,dict(d73,historical69_node_pool_identity_asof_complete=True))),
        'D73_ACCEPTANCE_SCOPE')
    names.append('WRONG_D66_OR_D73_SCOPE_REFUSED')
    fixture=attach(Path(m['test_provider.py']['path']),reader.read(m['test_provider.py']),'_d81_reuse_d79_fixture')
    old=attach(Path(m['history_provider.py']['path']),reader.read(m['history_provider.py']),'_d81_old_exact_d79')
    sess,nodes,arrays,roster_index=fixture.core_inputs()
    a=old.NodeRoster(nodes,arrays,roster_index,sess,'ARTIFICIAL')
    b=actual.NodeRoster(nodes,arrays,roster_index,sess,'ARTIFICIAL')
    before=b.members(fixture.NOW)
    original_evidence=b.slot(fixture.NOW,'SHARADAR:101')
    assert before==a.members(fixture.NOW)
    before_count=int(np.count_nonzero(arrays['state'][1]==1))
    arrays['state'][1,0],arrays['state'][1,3]=arrays['state'][1,3],arrays['state'][1,0]
    arrays['reason'][1,0]=2
    arrays['master_line'][0]=999
    nodes[1]['uses'][0]['lag_node']='HISTORY:200001'
    assert int(np.count_nonzero(arrays['state'][1]==1))==before_count
    assert a.members(fixture.NOW)!=before and b.members(fixture.NOW)==before
    assert b.slot(fixture.NOW,'SHARADAR:101')==original_evidence
    assert b.nodes[fixture.NOW]['uses'][0]['lag_node']==fixture.ROLL
    assert not b.state.flags.writeable and not b.master.flags.writeable
    names.append('SAME_COUNT_SWAPPED_NATIVE_DOES_NOT_ALIAS')
    assert reader.total==0 and len(reader.seen)==0
    class StopBeforePrepared(BoundReader):
        def read(self,pin,prepared=False):
            if prepared:
                assert pin==next(r for r in plan['references'] if r['path'].endswith('/XNAS_alias_schedule_1971_2026.csv.gz'))
                raise ValueError('PREPARED_BOUNDARY_REACHED_NO_OPEN')
            return super().read(pin,prepared)
    boundary=StopBeforePrepared(reader.caps)
    expect(lambda:collect(plan,boundary), 'PREPARED_BOUNDARY_REACHED_NO_OPEN')
    assert boundary.total==0 and not boundary.seen
    names.append('ACTUAL_COLLECT_PUBLIC_PATH_REACHES_FIRST_PAYLOAD_BOUNDARY')
    import os
    report=dict(status='D81_METADATA_AND_ARTIFICIAL_ONLY_PASS',pid=os.getpid(),checks=names,
        original_source_reads=0,real_prepared_opens=0,model_or_effect_calls=0,
        original_D79_mutation_reproduced=True,new_aliased_mutation=False,D66_status=d66['status'],D73_status=d73['status'])
    path=Path(sys.argv[1]) if len(sys.argv)>1 else H/'test_result.json'
    with path.open('x') as f:json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
    print(report['status'],report['pid'],len(names),flush=True)


if __name__=='__main__':
    main()
