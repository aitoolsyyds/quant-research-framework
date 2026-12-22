import urllib.request,urllib.parse,json,time,pathlib
P=pathlib.Path(__file__).resolve().parent
qs=[('sma_aapl_202012',dict(symbol='AAPL',interval='1day',time_period=30,start_date='2020-12-01',end_date='2020-12-31',outputsize=5000)),('sma_aapl_201001',dict(symbol='AAPL',interval='1day',time_period=30,start_date='2010-01-01',end_date='2010-01-31',outputsize=5000)),('sma_msft_202012',dict(symbol='MSFT',interval='1day',time_period=30,start_date='2020-12-01',end_date='2020-12-31',outputsize=5000)),('sma_alxn_202012',dict(symbol='ALXN',interval='1day',time_period=30,start_date='2020-12-01',end_date='2020-12-31',outputsize=5000)),('rsi_aapl_202012',dict(symbol='AAPL',interval='1day',time_period=14,start_date='2020-12-01',end_date='2020-12-31',outputsize=5000)),('time_series_aapl_2020',dict(symbol='AAPL',interval='1day',start_date='2020-09-01',end_date='2020-12-31',outputsize=5000))]
out=[]
for i,(name,args) in enumerate(qs):
 if i:time.sleep(9)
 endpoint=name.split('_')[0] if not name.startswith('time_series') else 'time_series';url='https://api.twelvedata.com/'+endpoint+'?'+urllib.parse.urlencode(dict(args,apikey='demo'))
 try:
  with urllib.request.urlopen(url,timeout=25) as r:d=json.load(r);status=r.status
 except urllib.error.HTTPError as e:d={'error':str(e)};status=e.code
 except Exception as e:d={'error':str(e)};status=None
 vals=d.get('values',[]);dates=[v.get('datetime','') for v in vals]
 rec={'name':name,'requested':args,'public_demo':True,'http_status':status,'response':d,'dates_in_requested_range':bool(dates) and all(args['start_date']<=x[:10]<=args['end_date'] for x in dates),'returned_count':len(vals)};out.append(rec);(P/'Twelve历史与证券请求实测.json').write_text(json.dumps(out,ensure_ascii=False,indent=2));print(name,status,len(vals),dates[:1],dates[-1:],rec['dates_in_requested_range'],flush=True)
 if status in [401,403,429]:break
