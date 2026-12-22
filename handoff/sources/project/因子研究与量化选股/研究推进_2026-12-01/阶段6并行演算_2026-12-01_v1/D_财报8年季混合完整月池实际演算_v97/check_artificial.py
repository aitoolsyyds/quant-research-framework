"""Call the actual D97 stack with D94 artificial prepared lanes."""
from functools import partial
import gzip
import json
import os
from pathlib import Path
import sys
from types import ModuleType

from run_mixed import H,authorize,bound,need

def main():
    x=authorize(Path(sys.argv[1]),sys.argv[2])
    b=x.b
    m=json.loads(bound(x.meta['public_core_manifest']))['members']['test_public.py']
    fixture=ModuleType('_d97_d94_fixture')
    sys.modules['mixed']=x.loader
    try:
        exec(compile(bound(m),m['path'],'exec'),fixture.__dict__)
    finally:
        sys.modules.pop('mixed')
    keys_before=set(x.audit.prepared)
    def only_artificial(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)):
            need(Path(os.fsdecode(args[0])).resolve() not in keys_before,'D97_ARTIFICIAL_REAL_PATH_OPEN')
    sys.addaudithook(only_artificial)
    stack=x.loader.adapt_stack(b,x.plan)
    parent=H/'artificial_v1'
    parent.mkdir()
    samples={}
    for name,args in [('complete',{}),('missing_quarter',{'gap':True})]:
        p=fixture.fixture(b,parent/name,**args)
        pins=[p['reference_snapshot'],*p['prepared_reads']['parts'][0]['files'].values()]
        events=[]
        reader=b.d92.PreparedReader(pins,events.append,sum(z['bytes'] for z in pins))
        data=b.ns['load_pool'](p,reader,stack,'ARTIFICIAL',1<<30)
        dest=parent/(name+'_buckets')
        dest.mkdir()
        commits,states,digest=b.bucket.execute_buckets(dest,p,data,stack,b.d92,'ARTIFICIAL',lambda _:None,
            b.bucket.Budget(dest,p['prospective_caps'],b.d92),
            calculation=partial(x.loader.calculate_mixed,d92=b.d92))
        rows={}
        for c in commits:
            for line in gzip.decompress(b.bucket.pinned(b.bucket.obj(c)['payload'])).splitlines():
                row=json.loads(line)
                if row['security_id']=='SHARADAR:101':
                    rows[row['source_id'].split(':')[-1]]=row
        need(len(rows)==8 and len(commits)==2 and len(reader.seen)==5 and len(events)==10,'D97_PUBLIC_EXACT_KEYS')
        samples[name]=dict(states=states,payload_keys=sum(states.values()),read_events=events,key_digest=digest)
        if name=='complete':
            literals=dict(AssetGrowth_q='1/2',CapTurnover_q='3',ChTax='1/5',GPlag_q='2',
                  OPLeverage_q='13/12',OperProfRDLagAT_q='19/10',rd_sale_q='1/20',sgr_q='1/2')
            need(all(rows[n]['raw_exact']==z for n,z in literals.items()),'D97_PUBLIC_LITERAL_REGRESSION')
        else:
            need(all(rows[n]['state']=='HELD' for n in ('CapTurnover_q','GPlag_q','OperProfRDLagAT_q'))
                 and rows['AssetGrowth_q']['raw_exact']=='1/2','D97_PUBLIC_REQUIRED_GAP')
    b.d92.write_json(parent/'result.json',dict(status='D97_ARTIFICIAL_BINDING_PASSED',pid=os.getpid(),
      checked_keys=32,literal_fractions=8,real_prepared_opens=0,independent_values_opened=0,
      control_bytes=x.audit.control_bytes,scenarios=samples))
    print('D97_ARTIFICIAL_BINDING_PASS',os.getpid(),32,x.audit.control_bytes,flush=True)

if __name__=='__main__':
    main()
