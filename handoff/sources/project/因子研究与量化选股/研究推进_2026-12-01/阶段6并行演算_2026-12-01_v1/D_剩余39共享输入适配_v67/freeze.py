"""Seal D67 inputs, code and artificial proofs without opening real bodies."""
import hashlib
import json
from pathlib import Path

H=Path(__file__).resolve().parent
CTL=H.parent.parents[1]/'中控/新中控接手_2026-12-01'

def pin(path):
    raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())

def load(name):return json.loads((H/name).read_bytes())

def write(name,obj):
    with (H/name).open('x') as out:
        json.dump(obj,out,ensure_ascii=False,indent=2);out.write('\n')

def main():
    p=load('readset.json')
    t=load('artificial/result.json')
    m=load('metadata_receipt.json')
    states=p['stage1_market']; g=p['stage2_history']; b=p['stage3_beta']
    status='D67_SHARED_SUPPLY_CODE_READY_ARTIFICIAL_PASS_REAL_INPUTS_NOT_RELEASED'
    assert (t['keys'],len(t['checks']),t['native_ids'],t['roster_nodes_resolved'])==(624,29,14,113)
    assert len(t['source_counts'])==39 and all(v==16 for v in t['source_counts'].values())
    assert t['real_price_financial_or_roster_payload_reads']==t['formula_calls']==t['effect_calls']==0
    assert m['quote_body_reads']==m['fiscal_body_reads']==m['source_footer_bytes']==0
    assert t['rss_peak']<1024*(1<<20) and t['threads']==2
    assert states['bucket08_cache_encoded_bytes']==63320321 and states['bucket08_original_reads']==0
    assert states['original_quote_body_bytes']==1525232845 and states['original_quote_footer_header_bytes']==1378863
    assert len(g['current_uncovered_history_months'])==51 and len(g['only_candidate_overlap'])==18
    assert b['legacy_reference_values_bytes']==22493034 and b['flags']==dict(FF3=False,RF=False,target_selected_pool=False)
    accept=CTL/'B65首完整桶年输入与事前答案中控限定验收_v1.json'
    bp=pin(accept)
    assert bp['sha256']=='e5075eead3612eeb62ea4480ec8cda000761ab22a0d4b7df3e501341b2b7e2bb'
    write('next_stage.json',dict(status='AWAIT_ACTUAL_INPUT_SCOPE_RELEASE',actual_bodies_read=0,
        readset=pin(H/'readset.json'),A73_B65_acceptance=bp,
        next=dict(roster_bytes=9909318,roster_command='compile_roster.py',bucket08_prepared=63320321,
                  bucket08_original=0,bucket08_command='market_prepare.py --bucket 8'),
        additional_controls=dict(calendar_bytes=p['XNAS_calendar']['bytes'],node_bytes=p['pins']['nodes']['bytes']),
        unresolved=['G2/B5 input overlap must be checked per field and affected native',
                    'G5 history physical coverage/identity scope 51 missing nodes',
                    'Beta 2021–25 dependent native market census not released',
                    'full real 624 packets and any predictor values not emitted']))
    names=['README.md','build_readset.py','compile_roster.py','market_prepare.py','supply.py',
           'test_supply.py','freeze.py','next_stage.json','readset.json','metadata_receipt.json',
           'metadata_receipt_v1.json','readset_metadata_v1.json','artificial_native.log',
           'artificial_stage1_native.log','retained_unreleased.log']
    paths=[H/n for n in names]+sorted((H/'artificial').iterdir())+sorted((H/'artificial_stage1').iterdir())
    files={str(x.relative_to(H)):pin(x) for x in paths}
    assert sum(x['bytes'] for x in files.values())<32*(1<<20)
    write('delivery_manifest.json',dict(status=status,members=files,
        tools=dict(metadata=dict(pid=m['pid'],exit=0,chunk='f26a61'),
                   artificial=dict(pid=t['pid'],exit=0,chunk='5d0c2a',checks=29,keys=624),
                   denied_before_io=dict(actual_child_exit=1,tool_check_exit=0,chunk='f7a42c')),
        source_values_or_FX_or_factor_calls=0))
    pmanifest=pin(H/'delivery_manifest.json')
    write('CODE_READY.json',dict(status=status,manifest=pmanifest,exact_keys=624,checks=29))
    assert all(pin(H/n)==v for n,v in files.items())
    print(json.dumps(dict(manifest=pmanifest,files=len(files),bytes=sum(x['bytes'] for x in files.values())),
                     ensure_ascii=False),flush=True)

if __name__=='__main__':main()
