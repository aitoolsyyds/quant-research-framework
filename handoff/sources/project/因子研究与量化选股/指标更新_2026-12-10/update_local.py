"""Update current local cards without rewriting frozen historical source/pins."""
from pathlib import Path
import json,hashlib,csv
P=Path(__file__).resolve().parent;B=P.parent/'资料整理/全量因子指标目录_2026-12-01';C=P.parent/'因子定义修正';A=P.parent/'定义权威复核_2026-12-10'
reg=json.loads((C/'CHE15_修正定义.json').read_text());ids=set(reg['affected_ids']);audit={r['定义ID']:r for r in csv.DictReader((A/'冻结527_权威定义与参数逐项复核.csv').open(encoding='utf-8-sig'))}
FALLBACK={'OSAP:2026.10:currat','OSAP:2026.10:pchcurrat','JKP-EXT251:caliq_cl'}
updated=[];proof=[];backups=P/'before';backups.mkdir(exist_ok=True)
for rel in ['osap/osap_331_source_cards_v1.0.0.json','literature/jkp153_root_reviewed_v3.json','literature/extension/jkp_extension251_complete_cards.json']:
 p=B/rel;st=p.stat();blob=p.read_bytes();data=json.loads(blob);rows=data['records']if isinstance(data,dict)else data;changes=[]
 for r in rows:
  sid=r.get('source_id',r.get('catalog_id'))
  if sid not in ids:continue
  r['project_implementation_current']={'updated_at':'2026-12-10','version':reg['version'],'supersedes_cash_only_mapping_for_new_research':True,'author_formula_unchanged':True,'cash_mapping':'CHE/CASH reconstructed from cashneq + investmentsc in the same selected filing, unit/currency and as-of time','affected_branch':'ONLY_KNOWN_NULL_FALLBACK'if sid in FALLBACK else'MAIN_OR_DERIVED_HELPER','required_additional_field':'fundamentals.investmentsc','missing_policy':'Do not assume missing investments are zero. Explicitly reported zero allowed. Reject invalid/future data.','entry':reg['current_entry'],'entry_signature':reg['current_entry_signature'],'verification':'Focused boundary checks and bounded saved AAPL annual facts passed; not all-market/all-history acceptance','compustat_exact_equivalence_claimed':False,'frozen_history_republished':False}
  changes.append(sid);updated.append(sid)
 if changes:
  backup=backups/(rel.replace('/','__'))
  if not backup.exists():backup.write_bytes(blob)
  assert p.stat().st_mtime_ns==st.st_mtime_ns,'Concurrent card edit'
  p.write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n');readback=json.loads(p.read_text());rr=readback['records']if isinstance(readback,dict)else readback
  assert all(next(x for x in rr if x.get('source_id',x.get('catalog_id'))==sid)['project_implementation_current']['version']==reg['version']for sid in changes)
  proof.append({'path':str(p),'before_sha256':hashlib.sha256(blob).hexdigest(),'after_sha256':hashlib.sha256(p.read_bytes()).hexdigest(),'updated_ids':changes,'backup':str(backup),'readback_verified':True})
assert set(updated)==ids and len(updated)==15
current={'version':'LOCAL_CLOUD_FACTOR_REVIEW_20261210_V1','updated_at':'2026-12-10','scope':'527 definitions /578 components; only15 confirmed native CASH mappings revised','formula_audit':str(A/'冻结527_权威定义与参数逐项复核.csv'),'cash_overrides':str(C/'当前修正.json'),'all_527_finally_accepted':False,'unresolved_count':254,'definitions':{sid:{'formula':r['权威公式'],'parameters':json.loads(r['冻结参数原文']),'authority_url':r['权威具体入口'],'review_status':('CHE_MAPPING_CORRECTED_NEW_RESEARCH_VERSION_NOT_FULL_EQUIVALENCE'if sid in ids else r['最终裁定']),'current_override':reg['version']if sid in ids else None,'automatic_historical_queue_migration':False}for sid,r in audit.items()}}
(P/'当前有效定义527.json').write_text(json.dumps(current,ensure_ascii=False,indent=2)+'\n');(P/'本地修改回执.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2));print('更新卡片',len(updated),'文件',len(proof),'当前定义',len(current['definitions']))
