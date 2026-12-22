"""Check the exact frozen locator layout and synthetic malformed variants."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path

from thinrunner import HERE, require_same_original_archive


def load(ref):
    p=Path(ref['path'])
    data=p.read_bytes()
    assert len(data)==ref['bytes'] and sha256(data).hexdigest()==ref['sha256']
    return json.loads(data)


def main():
    evidence=json.loads((HERE.parent/'A_MONTH61跨期真实核算_v81'/'diagnosis.json').read_bytes())['evidence']
    d=load(evidence['g2_descriptor'])
    g=load(evidence['a71_geometry'])
    assert g['original_prefix']!=d['source_row_group_prefix']
    assert g['original_limit']==d['source']['source_rows']==45635360
    require_same_original_archive(g,d)
    assert len(g['original_prefix'])==d['source']['source_row_groups']==372
    tests={}
    for name in ('middle_start','wrong_limit','missing_terminal','source_file','source_count',
                 'both_wrong_first','both_unsorted','illegal_terminal','noninteger_G2_start'):
        geom,desc=deepcopy(g),deepcopy(d)
        if name=='middle_start':
            desc['source_row_group_prefix'][120]+=1
        elif name=='wrong_limit':
            desc['source_row_group_prefix'][-1]-=1
        elif name=='missing_terminal':
            desc['source_row_group_prefix'].pop()
        elif name=='source_file':
            desc['source']['source_file_id']='wrong'
        elif name=='source_count':
            desc['source']['source_rows']-=1
        elif name=='both_wrong_first':
            geom['original_prefix'][0]=desc['source_row_group_prefix'][0]=1
        elif name=='both_unsorted':
            for starts in (geom['original_prefix'],desc['source_row_group_prefix']):
                starts[2],starts[3]=starts[3],starts[2]
        elif name=='illegal_terminal':
            geom['original_prefix'][-1]=desc['source_row_group_prefix'][-2]=geom['original_limit']
        else:
            desc['source_row_group_prefix'][0]=False
        try:
            require_same_original_archive(geom,desc)
        except ValueError as exc:
            assert str(exc)=='SAME_ORIGINAL_PHYSICAL_ARCHIVE'
            tests[name]='rejected'
        else:
            raise AssertionError(name)
    result=dict(status='EXACT_FROZEN_METADATA_POSITIVE_AND_NINE_NEGATIVES_PASS',pid=os.getpid(),
                group_starts=372,terminal=45635360,old_literal_array_equality=False,
                matched_source_snapshot_exact=True,negative_tests=tests,prepared_body_reads=0,
                formula_calls=0,observed_production_attempts_retried=0)
    with (HERE/'geometry_verification.json').open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2)
        f.write('\n')
    print(json.dumps(result,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
