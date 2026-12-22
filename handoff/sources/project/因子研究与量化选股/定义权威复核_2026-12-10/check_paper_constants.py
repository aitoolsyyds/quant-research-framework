from pathlib import Path
import re,json
P=Path(__file__).resolve().parent;ROOT=P.parent.parent
text=(P/'formulaic101_official_v3.txt').read_text();cat=json.loads((ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_REAL统一计算入口_v46/catalog.json').read_text())['records'];rows=[]
for sid,r in cat.items():
 if not sid.startswith('FORMULAIC101:'):continue
 number=int(sid.split(':')[1]);m=re.search(r'(?:^|\f)Alpha#'+str(number)+r':\s*',text,re.M);assert m,sid
 depth=0;seen=False;expression=''
 for ch in text[m.end():]:
  expression+=ch
  if ch=='(':depth+=1;seen=True
  elif ch==')':depth-=1
  if seen and depth==0:break
 # Lex identifiers as whole tokens so adv20 is not accidentally another numeric constant.
 tokens=re.findall(r'[A-Za-z_][A-Za-z_0-9.]*|\d+\.\d*|\.\d+|\d+',expression)
 literals=[t for t in tokens if re.fullmatch(r'\d+(?:\.\d*)?|\.\d+',t)]
 local=r['parameters']['preserved_numeric_constants'];rows.append({'source_id':sid,'official_pdf_constants':literals,'frozen_constants':local,'exact_equal':literals==local})
(P/'formulaic39_原PDF常数独立核对.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2));print('official PDF independent constant checks',len(rows),'matches',sum(r['exact_equal']for r in rows));print('differences',[r for r in rows if not r['exact_equal']])
