"""Fresh artificial construction from analytic geometry/public literal predicates.
No old source/real windows, results or previously discovered numeric arrays used.
"""
from datetime import datetime,timedelta,timezone
import math

def columns(n=48):
 a={f:[]for f in['open','high','low','close']}
 for i in range(n):
  centre=40+i/8+math.sin(i*.7);o=centre+((i%5)-2)/4;c=centre+((i%7)-3)/4
  for f,v in {'open':o,'close':c,'high':max(o,c)+2,'low':min(o,c)-2}.items():a[f].append(float(v))
 return a

def packet(cols):
 n=len(cols['open']);cal=[];rows=[];p='ARTIFICIAL:CANDLE_NEW'
 for i in range(n):
  d=datetime(2005,1,1,21,tzinfo=timezone.utc)+timedelta(days=i);c={'date':d.date().isoformat(),'close_at':d.isoformat(),'ready_at':(d+timedelta(days=1)).isoformat()};cal.append(c)
  rows.append({'security_id':p,'index':i,'observed':True,'fields':{f:{'value':float(cols[f][i]),'state':'VALID','source_field':'stocks.'+f,'unit':'USD_PER_SNAPSHOT_SPLIT_SHARE','available_at':c['ready_at'],'locator':f'ARTIFICIAL:FRESH_GEOMETRY:{f}:{i}'}for f in cols}})
 return {'origin':'ARTIFICIAL','snapshot':'ARTIFICIAL_FRESH_CANDLES_1','calendar_id':'ARTIFICIAL_DAILY_LOGICAL_NOT_EXCHANGE','ids':[p],'calendar':cal,'rows':rows,'schedules':[{'period_id':cal[-1]['date'][:7].replace('-',''),'index':n-1,'signal_at':cal[-1]['ready_at'],'output_ids':[p]}]}

def engulf(equal=False,bear=False):
 # Old red body [50,54] is strictly engulfed by a green [49,55], or one boundary
 # touched at50 =>80. Reflection around52 gives a fresh bearish literal -100.
 a={'open':[52.,54.,50. if equal else 49.],'close':[53.,50.,55.],'high':[56.,56.,57.],'low':[48.,48.,47.]}
 if bear:
  a={'open':[104-x for x in a['open']],'close':[104-x for x in a['close']],'high':[104-x for x in a['low']],'low':[104-x for x in a['high']]}
 return a

def confirmation(mod=False,confirm=True):
 # Newly constructed affine form of the public shape relations: broad ranges,
 # shrinking inside bars, down break interpreted bullish; later close > saved high.
 n=11 if mod else 6;a={'open':[30.]*n,'close':[30.]*n,'high':[40.]*n,'low':[20.]*n}
 tail=[(30.,38.,22.,30.),(30.,36.,24.,30.),(28.,34.,22.,28.)]if not mod else[(30.,40.,20.,30.),(24.,38.,22.,23.),(28.,36.,24.,28.),(26.,34.,22.,26.)]
 for i,row in enumerate(tail,n-len(tail)):
  for f,v in zip(['open','high','low','close'],row):a[f][i]=v
 for f,v in zip(['open','high','low','close'],[38. if confirm else 36.,42.,26.,38. if confirm else 36.]):a[f].append(v)
 return a
