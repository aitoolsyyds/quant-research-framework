"""Public exact scopes and artificial product/authority regressions. No result body."""
import ast
from copy import deepcopy
import json
import os
from pathlib import Path

import compare_wave as q

COLLECT='256a28c6d2072f7902b892f70701fc6c1439ea5f88dbca936ec962788daaa05c'


def envelope(b):
    p=b.H/'product_envelope_qa.py'
    raw=q.prior_binding().pinned_delivery(b.H,q.prior_binding().B81_MAN,p.name)
    fn,=[n for n in ast.parse(raw).body if getattr(n,'name','')=='envelope']
    env={'Path':Path}
    exec(compile(ast.Module(body=[fn],type_ignores=[]),str(p),'exec'),env)
    return env['envelope']


def reject(fn):
    try:
        fn()
    except (ValueError,KeyError):
        return
    raise AssertionError('EXPECTED_REJECTION')


def main():
    collector=q.A99/'collect_wave.py'; src=q.read(collector,COLLECT).decode()
    need=('PRODUCERS=A98/\'native_wave_v99\'', "output=HERE/f'job_{job_id}'",
          "PRODUCERS/f'exit_{job_id}.json'","PRODUCERS/f'native_{job_id}.log'",
          'PRODUCED_AWAITING_B92_INDEPENDENT_COMPARISON')
    assert all(x in src for x in need)
    results={}; source_scopes={};pos=neg=0
    for bucket in q.BUCKETS:
        b,v=q.setup(bucket);x,ax,start=v.load_b72();c=ax.Control();refs,builds,summary,record=v.source_controls(c,ax)
        geom=x.prepared_geometry(c)
        assert len(geom['carrier_ranges']['1'])=={35:12,44:10}[bucket]
        yearly={}
        for y,s in summary.items():
            p,prod,e,l=q.envelope_paths(bucket,y)
            fp=lambda p:dict(path=str(p),bytes=3,sha256='f'*64)
            doc=dict(status='PRODUCED_AWAITING_B92_INDEPENDENT_COMPARISON',files=[fp(prod),fp(e),fp(l)])
            assert q.declared_members(doc,prod,bucket,y)=={prod.name:fp(prod)}
            altered=deepcopy(doc);altered['files'][1]['path']=str(q.A99/'exit_fake.json')
            reject(lambda:q.declared_members(altered,prod,bucket,y))
            art=envelope(b)(v,record[y],s,y);art['bucket']=bucket
            parts=v.check_product(art,record[y],s,y)
            assert len(parts[2])==s['parts']
            reject(lambda:v.check_product(dict(art,bucket=44 if bucket==35 else 35),record[y],s,y))
            reject(lambda:v.check_product(dict(art,native_exit=1),record[y],s,y))
            reject(lambda:v.check_product(dict(art,key_sha256='f'*64),record[y],s,y))
            d=dict(status='ARTIFICIAL_CONTROLLER_UNIT_TEST',B92_expected_ready_sha256=q.BUCKETS[bucket][0],efficacy=False,
                   years=[dict(bucket=bucket,year=y,job_id=f'{bucket:02}_{y}',manifest=fp(p),production_result=fp(prod))])
            assert q.validate_readset(d)==(bucket,[y])
            reject(lambda:q.validate_readset(dict(d,efficacy=True)))
            reject(lambda:q.validate_readset(dict(d,B92_expected_ready_sha256='a'*64)))
            reject(lambda:q.validate_readset(dict(d,years=d['years']*2)))
            yearly[y]=dict(s,products=len(art['output_pins']))
            pos+=3;neg+=7
        receipts=c.json(v.B75/'expected_v1/oracle_receipt.json',refs['expected_v1/oracle_receipt.json'])
        source_scopes[bucket]=receipts['source_contracts']
        known_encoded=301548+sum(refs[name]['bytes'] for name in ('verified_input_v1/sample_prefix.parquet',
                      'expected_v1/expected_rows.jsonl.gz','expected_v1/dependency_nodes.jsonl.gz'))
        assert known_encoded<32*2**20
        results[bucket]=dict(years=yearly,source_contracts=61,formal_keys=sum(j['full_keys'] for j in summary.values()),
            samples=sum(j['sample_keys'] for j in summary.values()),oracle_plus_reference_encoded_bytes=known_encoded,
            carrier_rowgroups=len(geom['carrier_ranges']['1']),controls=c.events,metered_controls=c.bytes+start)
    assert source_scopes[35]==source_scopes[44]
    assert sum(z['formal_keys'] for z in results.values())==949404 and sum(z['samples'] for z in results.values())==46848
    status=dict(status='PASS_A98_PUBLIC_ARTIFICIAL_RESULT_BINDINGS',pid=os.getpid(),artificial_positive_tests=pos,
        artificial_rejections=neg,buckets=results,numeric_result_body_opens=0,oracle_numeric_payload_opens=0,
        source_body_opens=0,labels_ic_effects=0,native_model_calls=0)
    with (q.H/'public_qa_result.json').open('x') as f:json.dump(status,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps({k:v for k,v in status.items() if k!='buckets'},ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
