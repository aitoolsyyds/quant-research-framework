from pathlib import Path
import json,hashlib,collections
import jsonschema
OUT=Path(__file__).resolve().parent
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
cards=[c for p in sorted(OUT.glob('batch_*_cards.json')) for c in json.loads(p.read_text())]
schema=json.loads((OUT/'source_card.schema.json').read_text())
for c in cards:jsonschema.validate(c,schema)
ids=[c['id'] for c in cards]
assert len(ids)==len(set(ids)) and len(ids)>=50
def no_empty(value,path):
 if isinstance(value,dict):
  assert value, path
  for k,v in value.items():no_empty(v,path+'/'+k)
 elif isinstance(value,list):
  assert value,path
  for i,v in enumerate(value):no_empty(v,path+'/'+str(i))
 elif isinstance(value,str):assert value.strip(),path
 elif value is None:raise AssertionError(path)
for c in cards:no_empty(c,c['id'])
registry=json.loads((OUT/'coverage_331.json').read_text())
assert len(registry)==331 and len({r['source_id'] for r in registry})==331
assert {r['id'] for r in registry if r['card_status'].startswith('已分批')}==set(ids)
manifest=json.loads((OUT/'source_manifest.json').read_text())
for p,h in manifest['read_only_sources_sha256'].items():assert sha(Path(p))==h,p
assert all(c['status']['预测验证'].startswith('本轮未验证') for c in cards)
assert all(c['role']=='Drop' for c in cards if c['signal_specific_test']['method_shape']=='blocked')
assert {c['id'] for c in cards if c['role']=='Drop'}=={'ConsNegRet','ConsPosRet','PosNegCons','invest','sinOrig'}
assert len({c['signal_specific_test']['test_design'] for c in cards})==len(cards)
assert len({c['principle_and_falsification']['failure_case'] for c in cards})==len(cards)
report={'result':'PASS_structure_and_source_readback_only','cards':len(cards),'registry':331,'remaining_incomplete':331-len(cards),'unique_tests':len({c['signal_specific_test']['test_design'] for c in cards}),'unique_failure_cases':len({c['principle_and_falsification']['failure_case'] for c in cards}),'role_counts':dict(collections.Counter(c['role'] for c in cards)),'source_hashes_checked':len(manifest['read_only_sources_sha256']),'source_unchanged':True,'paper_full_text_confirmed':0,'factor_or_backtest_executed':False,'notion_written':False}
(OUT/'validation_report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
hashes=[]
for p in sorted(OUT.iterdir()):
 if p.is_file() and p.name!='SHA256SUMS.txt':hashes.append(sha(p)+'  '+p.name)
(OUT/'SHA256SUMS.txt').write_text('\n'.join(hashes)+'\n')
print(json.dumps(report,ensure_ascii=False))
print('batch_sha256',sha(OUT/'batch_001_50_cards.json'))
