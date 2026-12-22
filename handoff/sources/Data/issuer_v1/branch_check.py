"""Exercise independent-purpose failures using an in-memory unavailable-source overlay, not file edits."""
from issuer_v1.integrity import *
from unittest.mock import patch
def run():
    personal_checks()
    output={}
    agent=Recheck()
    src=Sources()
    for name in ('health02.py','issuer_v1/branch_check.py','issuer_v1/integrity.py'):src.code(name)
    with locked(MVP,False):
        initial={k:(DATA/k/'current.json').read_bytes() for k in EXT}
        base=independent_groups(agent)
        verify_snapshot(agent,base)
        require(len(base)==5 and all(v=='一致' for v in base.values()),'base check')
        labels=list(base)
        raw=agent.confirm
        for p,expected in [(DATA/'entitlement-personal.json',[1,2,4]),(BASE/'index-facts.json',[0,1,3,4]),
                           (DIR/'CNMSshvol20191129.txt',[2]),(DATA/'readback-issuer-01.json',[3,4]),
                           (DATA/'readback-issuer-pair-01.json',[4]),(DATA/MATCH/'current.json',[1,4]),
                           (DATA/PUBLIC/'current.json',[0,1,3,4]),(DATA/KIND/'current.json',[2])]:
            def missing(path,h):
                if path==p:raise FileNotFoundError('unavailable in memory')
                return raw(path,h)
            with patch.object(agent,'confirm',missing):
                observed=independent_groups(agent)
                verify_snapshot(agent,observed)
            affected=[i for i,key in enumerate(labels) if observed[key]!='一致']
            require(affected==expected,'impact '+p.name+' '+str(affected))
            output[str(p.relative_to(DATA))]=[labels[i] for i in affected]
        final=independent_groups(agent)
        verify_snapshot(agent,final)
        require(final==base and all((DATA/k/'current.json').read_bytes()==v for k,v in initial.items()),'not restored')
    return dict(schema='02-local-dependency-tests/1',initial=base,restored=final,states_after_recovery_equal=True,
            fault_method='FileNotFoundError injected only into local memory',unavailable_groups_only=output,
            release_changes=False,inputs=src.pins,release_hashes=EXT)
if __name__=='__main__':
    doc=run()
    p=BASE/'branch-checks.json'
    with locked(BASE,True):
        if not p.exists():put(p,encode(doc))
        require(encode(doc)==p.read_bytes(),'prior test changed')
    print('independent controls',len(doc['unavailable_groups_only']),digest(p))
