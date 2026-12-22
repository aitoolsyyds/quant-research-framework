"""Inspect existing artificial failures' DFT windows, no real inputs."""
import sys,json,math,importlib.util
from pathlib import Path
from decimal import Decimal,localcontext
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;A=H.parent/'A_剩余18与非close接口_v6'
s=importlib.util.spec_from_file_location('B_dftexplain',A/'oracle.py');o=importlib.util.module_from_spec(s);s.loader.exec_module(o)
fixtures={'flat':[7.]*180,'high_offset':[1e15+float((i%17)*2)+i*.25 for i in range(150)],'gapless_jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)],'alternating':[10.+(2. if i%2 else-1.)for i in range(150)]}
rows=[]
with localcontext()as ctx:
 ctx.prec=80
 for name,x in fixtures.items():
  dec=tuple(o.D(v)for v in x);ctxrows={r[0]:r for r in o.hilbert_context(dec,37)}
  for t in ([63]if name=='flat'else[63,64,85,130]):
   sm=ctxrows[t];N=int(sm[4]+Decimal('.5'));win=[ctxrows[j][1]if j in ctxrows else Decimal(0)for j in range(t,t-N,-1)]
   re=sum((o.sin(Decimal(j)*2*o.PI/N)*v for j,v in enumerate(win)),Decimal(0));im=sum((o.cos(Decimal(j)*2*o.PI/N)*v for j,v in enumerate(win)),Decimal(0));norm=(re*re+im*im).sqrt()
   rows.append(dict(fixture=name,ordinal=t,N=N,complete_window=all(j in ctxrows for j in range(t,t-N,-1)),smoothed_range=str(max(win)-min(win)),all_identical=len(set(win))==1,projection_norm=str(norm),L1_input=str(sum(map(abs,win))),relative_projection_norm=str(norm/sum(map(abs,win)))if any(win)else'undefined',even_N_alternating_exact_cancellation=(name=='alternating'and N%2==0 and min(range(t,t-N,-1))>=37)))
(H/'DFT_window_diagnostics.json').write_text(json.dumps({'scope':'selected artificial contexts; not all residuals attributed','rows':rows},indent=2)+'\n')
print(json.dumps(rows))

