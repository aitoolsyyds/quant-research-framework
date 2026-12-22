from pathlib import Path
import csv,json,hashlib
HERE=Path(__file__).resolve().parent;BASE=HERE.parent.parent
MASTER=BASE/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 source=json.loads((HERE/'EVIDENCE_WORKLIST.json').read_text());index={}
 with MASTER.open(newline='') as f:
  for line,row in enumerate(csv.DictReader(f),2):
   native=int(row['permaticker']);assert native not in index;index[native]=(line,row)
 assert len(index)==21052
 out=[]
 fields=['ticker','name','category','cusips','figi','secfilings','current_company_cik_candidate','firstpricedate','lastpricedate','category_scope']
 for item in source['rows']:
  line,row=index[item['native']];assert line==item['master_line'] and row['security_id']==f"SHARADAR:{item['native']}"
  out.append(item|dict(identity_snapshot={k:row[k] for k in fields},identity_source=dict(path=str(MASTER),physical_csv_line=line),identity_warning='Snapshot ticker/name/CIK candidate are search aids, not historical type proof or approved issuer-to-security bridge'))
 result=dict(status='ALL_UNKNOWN_ENTITIES_EXACT_NATIVE_AND_PHYSICAL_MASTER_LINE_JOINED_NOT_RECLASSIFIED',entities=len(out),unknown_security_months=sum(x['affected_months'] for x in out),source_worklist=pin(HERE/'EVIDENCE_WORKLIST.json'),master=pin(MASTER),rows=out,qualification_changed=False,formal_credit=0,efficacy_authorized=False,effects=False)
 (HERE/'IDENTITY_EVIDENCE_WORKLIST.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in result.items() if k not in ['rows','master','source_worklist']},ensure_ascii=False))
if __name__=='__main__':main()
