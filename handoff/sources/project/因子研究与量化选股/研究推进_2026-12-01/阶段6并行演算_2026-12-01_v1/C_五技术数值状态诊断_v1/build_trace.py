"""Copy public C only, insert state writes; frozen source and production remain unchanged."""
from pathlib import Path
import json,hashlib,subprocess
H=Path(__file__).resolve().parent;A=H.parent/'A_剩余18与非close接口_v6';B=H.parents[2]
PUB=B/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input'
code=(A/'source_reference.c').read_text();pins=[]
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
preamble='''static double c_rows[4][2048][20];
void c_reset(void){memset(c_rows,0,sizeof(c_rows));}
double* c_trace_data(int f){return &c_rows[f][0][0];}
void c_trace(int f,int t,double sm,double detr,double q,double i,double period,double sp,double n,double re,double im,double phase,double si,double lead,double mode,double days,double tl,double ov,double alpha,double mama,double fama){
 double* p=c_rows[f][t];double v[20]={sm,detr,q,i,period,sp,n,re,im,phase,si,lead,mode,days,tl,ov,alpha,mama,fama,1};for(int j=0;j<20;j++)p[j]=v[j];}
'''
code=code.replace('#include <float.h>','#include <float.h>\n'+preamble)
for f,name in enumerate(['mama','ht_dcphase','ht_sine','ht_trendmode']):
 p=PUB/name/(name+'.c');s=p.read_text();pins.append(pin(p))
 if name=='mama':
  s=s.replace('      /* Calculate MAMA, FAMA */','      double c_alpha=tempReal;\n      /* Calculate MAMA, FAMA */')
  call='c_trace(0,today,smoothedValue,detrender,Q1,(today%2==0?I1ForEvenPrev3:I1ForOddPrev3),period,0,0,Re,Im,prevPhase,0,0,0,0,0,0,c_alpha,mama,fama);'
 else:
  extras='0,0,0,0,0,0'
  if name=='ht_sine':extras='0,0,0,0,0,0'  # Source writes sin directly; native outputs retained separately.
  if name=='ht_trendmode':extras='sine,leadSine,trend,daysInTrend,trendline,(trendline!=0.0 && fabs((smoothedValue-trendline)/trendline)>=0.015)'
  call=f'c_trace({f},today,smoothedValue,detrender,Q1,(today%2==0?I1ForEvenPrev3:I1ForOddPrev3),period,smoothPeriod,DCPeriodInt,realPart,imagPart,DCPhase,{extras},0,0,0);'
 marker='      /* Ooof... let\'s do the next price bar now! */';assert s.count(marker)==1
 s=s.replace(marker,'      '+call+'\n'+marker)
 dest=H/(name+'_trace.c');dest.write_text(s)
 needle='#include "'+str(p)+'"';assert needle in code;code=code.replace(needle,'#include "'+str(dest)+'"')
(H/'trace_source_reference.c').write_text(code)
cmd=['/usr/bin/clang','-shared','-fPIC','-O2','-fno-fast-math','-ffp-contract=off',str(H/'trace_source_reference.c'),'-o',str(H/'trace.dylib')]
r=subprocess.run(cmd,text=True,capture_output=True)
(H/'compile_receipt.json').write_text(json.dumps(dict(command=cmd,exit=r.returncode,stdout=r.stdout,stderr=r.stderr,source_public_pins=pins,instrumentation_only=True),ensure_ascii=False,indent=2)+'\n')
print(json.dumps(dict(status='COMPILED'if r.returncode==0 else'FAILED',exit=r.returncode,stderr=r.stderr[:2000])))
raise SystemExit(r.returncode)
