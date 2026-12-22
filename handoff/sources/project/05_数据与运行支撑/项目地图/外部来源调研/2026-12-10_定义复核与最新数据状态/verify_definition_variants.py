"""Independent formula diagnoses, read-only existing authenticated response; no signals/production writes."""
from pathlib import Path
import json,csv,math,collections,hashlib
P=Path(__file__).resolve().parent;OLD=P.parent/'2026-12-10_免费来源进一步确认';w=json.loads((OLD/'BQ32_AAPL2018_2020_实际免费响应.json').read_text());merged={}
for run in w['runs']:
 for r in run['response']['data']:merged.setdefault(r['date'],{}).update(r)
a=[merged[k]for k in sorted(merged)];last={r['date'][:7]:i for i,r in enumerate(a)};targets=[i for m,i in last.items()if m>='2018-03'];out=[]
def add(name,day,local,external,note):out.append({'核查':name,'日期':day,'独立公式值':local,'外部值':external,'绝对差':abs(local-external),'说明':note})
def ema(x,n):
 z=math.fsum(x[:n])/n;out=[None]*(n-1)+[z];k=2/(n+1)
 for v in x[n:]:z=k*v+(1-k)*z;out.append(z)
 return out
close=[r['close']for r in a];tp=[(r['high']+r['low']+r['close'])/3 for r in a];ec=ema(close,20);et=ema(tp,20)
tr=[max(r['high']-r['low'],abs(r['high']-a[i-1]['close']),abs(r['low']-a[i-1]['close']))if i else r['high']-r['low']for i,r in enumerate(a)];atr=[None]*10+[math.fsum(tr[1:11])/10]
for v in tr[11:]:atr.append((atr[-1]*9+v)/10)
for i in targets:
 day=a[i]['date'];changes=[close[j]-close[j-1]for j in range(i-13,i+1)];den=math.fsum(abs(x)for x in changes);classic=100*math.fsum(changes)/den if den else 0;add('CMO_滚动14日经典公式',day,classic,a[i]['cmo'],'与Wilder递归版本分别核对，不能同名推等价')
 if day>='2020-01-01':
  add('KC_EMA20收盘价中线',day,ec[i],a[i]['kc_middle'],'排除前缀初期后检验供应商是否用close而非typical')
  add('KC_EMA20典型价中线',day,et[i],a[i]['kc_middle'],'本地冻结选择typical，属于不同输入')
  add('KC_close上轨2ATR10',day,ec[i]+2*atr[i],a[i]['kc_upper'],'独立WilderATR10与EMA20close')
 for shift in [0,26]:
  j=i-shift
  if j<51:continue
  midpoint=lambda n:(max(r['high']for r in a[j-n+1:j+1])+min(r['low']for r in a[j-n+1:j+1]))/2
  spanA=(midpoint(9)+midpoint(26))/2;spanB=midpoint(52)
  add('ICHIMOKU_SpanA_滞后'+str(shift),day,spanA,a[i]['senkou_span_a'],'比较计算日与显示日，不把图形位移判为数学错误')
  add('ICHIMOKU_SpanB_滞后'+str(shift),day,spanB,a[i]['senkou_span_b'],'26交易日显示位置与同日计算值分别处理')
# Analyze cumulative offsets against frozen outputs; whether subtracting a single initial offset explains every sample.
f=list(csv.DictReader((OLD/'BQ32_34个月末_冻结纯核逐值对照.csv').open(encoding='utf-8-sig')))
for n,field in [('OBV','obv'),('AD','ad')]:
 z=[r for r in f if r['定义ID']=='TALIB::'+n];offset=float(z[0]['API值'])-float(z[0]['冻结纯核_同源输入'])
 for r in z:add(n+'_扣除单一累计基准',r['日期'],float(r['冻结纯核_同源输入'])+offset,float(r['API值']),'仅检验累计差是否为常数，不自动准许校正后发布')
with (P/'差异根因_独立公式对照.csv').open('w',encoding='utf-8-sig',newline='')as f:
 z=csv.DictWriter(f,fieldnames=list(out[0]));z.writeheader();z.writerows(out)
summary={name:{'pairs':len(z:=[r for r in out if r['核查']==name]),'max_abs_difference':max(r['绝对差']for r in z)}for name in dict.fromkeys(r['核查']for r in out)}
(P/'差异根因_诊断统计.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2));print(json.dumps(summary,ensure_ascii=False,indent=2))
