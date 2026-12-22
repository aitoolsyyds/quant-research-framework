"""Independent Python binary64 source-profile recurrence, not ideal math reference."""
def run(columns,p):
 h,l,c,v=(columns[f]for f in ['high','low','close','volume']);N=len(h);f,s,g=(p[k]for k in ['optInFastPeriod','optInSlowPeriod','optInSignalPeriod']);beg=max(f,s,g);betaF=(f-1)/(f+1);kF=1-betaF;betaS=(s-1)/(s+1);kS=1-betaS;betaG=(g-1)/(g+1);kG=1-betaG
 if betaF<.5:betaF=1-kF
 if betaS<.5:betaS=1-kS
 if betaG<.5:betaG=1-kG
 prevHLC=h[0]+l[0]+c[0];prevDM=h[0]-l[0];prevTrend=1.;cm=ef=es=sig=0.;out=[];states=[]
 for t in range(1,N):
  hlc=h[t]+l[t]+c[t];dm=h[t]-l[t];trend=1. if hlc>prevHLC else-1. if hlc<prevHLC else prevTrend;cm=prevDM+dm if t==1 or trend!=prevTrend else cm+dm;vf=0. if cm==0. else v[t]*abs(2.*(dm/cm)-1.)*100.*trend
  if t==1:ef=es=vf;line=0.;sig=0.
  else:ef=kF*vf+betaF*ef;es=kS*vf+betaS*es;line=ef-es;sig=kG*line+betaG*sig
  states.append({'ordinal':t,'hlc':hlc,'trend':trend,'cm':cm,'vf':vf,'fastEMA':ef,'slowEMA':es,'signal':sig})
  if t>=beg:out.append([line,sig])
  prevHLC,prevDM,prevTrend=hlc,dm,trend
 return beg,out,states
