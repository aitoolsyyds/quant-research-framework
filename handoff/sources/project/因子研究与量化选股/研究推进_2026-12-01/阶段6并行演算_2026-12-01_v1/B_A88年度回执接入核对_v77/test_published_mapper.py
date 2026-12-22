"""Exercise the actual A88 metadata transform on new, fabricated receipts."""
from pathlib import Path
import ast
import json
import os

from preflight_a88 import A87,H,N,read,check,load_b76,raw_fixture

A88=N/'A_MONTH61成功年份比较入口_v88'
CODE='a8351eac564152cb0a194d3f6a75a748681b79ea3cb512362ab714c3ceab3a64'


def main():
    v,_=load_b76();_,ax,setup=v.load_b72();c=ax.Control();_,_,summaries,records=v.source_controls(c,ax)
    from collections import Counter
    raw=read(A88/'adapt_a87_receipts.py',CODE)
    fn=next(o for o in ast.parse(raw).body if isinstance(o,ast.FunctionDef) and o.name=='adapt')
    test_out={}
    for y in (2011,2012):
        r=records[y];s=summaries[y];fixture=raw_fixture(v,y,r,s)
        source=A87/'year_receipts'/f'{y}.json'
        src_pin=dict(path=str(source),bytes=1,sha256='e'*64)
        def mock_read(path,expect=None):
            if path==source:return fixture,src_pin
            if path==Path(r['release_ref']['path']):
                check(expect==fixture['release'],'STRICT_MOCK_RELEASE_REFERENCE');return r['release'],expect
            check(path==Path(fixture['plan']['path']) and expect==fixture['plan'],'STRICT_MOCK_PLAN_REFERENCE')
            return r['plan'],expect
        env=dict(A87=A87,READY_SHA=v.B75_READY,read=mock_read,Path=Path,Counter=Counter)
        exec(compile(ast.Module([fn],type_ignores=[]),'<A88 frozen public adapt function>','exec'),env)
        adapted=env['adapt'](y)
        root,payload,commit,_=v.check_product(adapted,r,s,y)
        check(root==Path(r['release']['run_path']) and adapted['original_A87_year_receipt']==src_pin and
              {x['path']:x for x in payload+commit}=={x['path']:x for x in fixture['all_linked_output_pins']},'A88_B76_BIJECTION_OF_PINS')
        test_out[y]=dict(full_keys=s['full_keys'],sample_keys=s['sample_keys'],parts=len(commit),linked_members=len(payload)+len(commit))
    doc=dict(status='PUBLISHED_A88_FUNCTION_PASSES_B76_ARTIFICIAL_ENVELOPE',pid=os.getpid(),public_mapper_sha=CODE,
        fixture_years=test_out,metered_public_controls=c.bytes+setup+len(raw),peer_values_opened=0,A87_year_receipts_opened=0,
        raw_prices_opened=0,efficacy=0)
    with (H/'mapper_artificial_result.json').open('xb') as f:f.write(v.canonical(doc)+b'\n')
    print(json.dumps(doc),flush=True)


if __name__=='__main__':main()
