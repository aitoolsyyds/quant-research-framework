"""Read own edge-audit output once plus official local documentation; no originalCSV reopens."""
from pathlib import Path
from collections import Counter,defaultdict
from html.parser import HTMLParser
import csv,io,json,hashlib
H=Path(__file__).resolve().parent;R=H.parents[2]
p=H/'dated_relation_edge_audit.csv';raw=p.read_bytes();digest=hashlib.sha256(raw).hexdigest();rows=list(csv.DictReader(io.StringIO(raw.decode())));readbytes=len(raw);del raw
cross=Counter();earlyclasses=set();earlyciks=set();pairs=defaultdict(dict)
for r in rows:
 early=r['at_or_before_20201231']=='True';cross[(r['endpoint_state'],'ON_OR_BEFORE_20201231'if early else'AFTER_20201231')]+=1
 if early and r['endpoint_state']=='DISTINCT_CLASSES_SAME_CURRENT_CIK':earlyclasses.update([r['left_native'],r['right_native']]);earlyciks.add(r['left_current_CIK'])
 pair=tuple(sorted((r['ticker_raw'],r['contraticker_raw'])));pairs[pair][(r['ticker_raw'],r['contraticker_raw'])]=r['date_raw']
reciprocal=sum(len(v)==2 for v in pairs.values());different=sum(len(v)==2 and len(set(v.values()))>1 for v in pairs.values())
doc=R/'研究数据/Sharadar全历史_2026-12-01/source_docs/docs_actions.html';blob=doc.read_bytes()
class Text(HTMLParser):
 def __init__(self):super().__init__();self.out=[]
 def handle_data(self,s):self.out.append(s)
t=Text();t.feed(blob.decode());text=' '.join(' '.join(t.out).split());needle='relations between different securities from the same issuer';assert needle in text
result=dict(status='DERIVED_OUTPUT_AND_PUBLIC_DOC_REVIEW_ONLY',derived_edge_audit_input=dict(path=str(p),bytes=readbytes,sha256=digest,reads=1),official_doc=dict(path=str(doc),bytes=len(blob),sha256=hashlib.sha256(blob).hexdigest(),verified_statement=needle),date_state_cross_tab=[dict(endpoint_state=k[0],date_scope=k[1],rows=v)for k,v in sorted(cross.items())],early_sameCIK_direct_relation_distinct_classes=len(earlyclasses),early_sameCIK_direct_relation_CIKs=len(earlyciks),reciprocal_unordered_pairs=reciprocal,reciprocal_pairs_differing_raw_dates=different,semantic_conclusion='Officialsource relationdeclaresdifferentsecurities ofsameissuer; emptyvalue isnotmissingrelationtype. Dateisdate-onlysourceassertion, notfullvalidityinterval/publicationproof. CurrentCIKagreement supportive butnotfullhistoricalcompanygraph.',original_CSV_reopens=0,prices_fundamentals_actions_raw_reads=0,factor_calculations=0)
(H/'dated_relation_cross_checks.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ['official_doc','derived_edge_audit_input']},ensure_ascii=False))
