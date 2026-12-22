"""Bounded public demo checks; <=7 requests/min, AAPL only, no private API key.

Checks endpoint responses and visible parameter mapping, not frozen numerical parity.
Stops on rate-limit/permission responses; never signs up, pays or alters production.
"""
import csv
import json
import pathlib
import time
import urllib.error
import urllib.parse
import urllib.request

OUT=pathlib.Path(__file__).resolve().parent
PRIOR=OUT.parent/'2026-12-10_冻结527免费与付费全量核查'
ROWS=list(csv.DictReader((PRIOR/'冻结527_逐项现成值与远程计算核查.csv').open(encoding='utf-8-sig')))
CAT=json.loads((PRIOR/'twelve_catalog.json').read_text())['data']
RESULT=OUT/'Twelve免费目录78项_公开demo检测.json'
MAP={'timeperiod':'time_period','optInTimePeriod':'time_period','optInFastPeriod':'fast_period','optInSlowPeriod':'slow_period','optInSignalPeriod':'signal_period','optInFastLimit':'fast_limit','optInSlowLimit':'slow_limit','optInAcceleration':'acceleration','optInMaximum':'maximum'}


def main():
    results=json.loads(RESULT.read_text()) if RESULT.exists() else []
    done={r['definition'] for r in results}
    selected=[r for r in ROWS if 'Twelve Data' in r['候选来源']]
    assert len(selected)==78
    for r in selected:
        if r['定义ID'] in done:continue
        endpoint=r['来源列或端点'].split(' | ')[0]
        assert endpoint in CAT and CAT[endpoint]['enable']
        visible=CAT[endpoint]['parameters'];frozen=json.loads(r['冻结参数']);mapped={};unmapped={}
        for key,value in frozen.items():
            candidate=MAP.get(key,key)
            if candidate in visible:mapped[candidate]=value
            else:unmapped[key]=value
        params=dict(symbol='AAPL',interval='1day',outputsize=2,apikey='demo',**mapped)
        url='https://api.twelvedata.com/'+endpoint+'?'+urllib.parse.urlencode(params)
        began=time.monotonic()
        rec={'definition':r['定义ID'],'endpoint':endpoint,'symbol':'AAPL','interval':'1day','mapped_frozen_params':mapped,'unmapped_frozen_params':unmapped,'public_demo_only':True,'source_catalog_outputs':CAT[endpoint]['output_values']}
        try:
            with urllib.request.urlopen(url,timeout=20) as response:
                body=response.read(150001);assert len(body)<=150000
                rec['http_status']=response.status;payload=json.loads(body)
            rec['response']=payload
            rec['result']='公开demo返回数值_非用户免费账号验收' if payload.get('status')=='ok' and payload.get('values') else '返回接口错误或无值'
            blocked=payload.get('code') in [401,403,429]
        except Exception as e:
            rec['result']='实际请求失败';rec['error']=str(e);blocked=isinstance(e,urllib.error.HTTPError) and e.code in [401,403,429]
        results.append(rec);RESULT.write_text(json.dumps(results,ensure_ascii=False,indent=2));print(len(results),r['定义ID'],rec['result'],flush=True)
        if blocked:
            print('Stopped: rate/permission response; no bypass or automatic retry.',flush=True);break
        # Deliberately below the published 8-credit/minute Basic ceiling.
        delay=9-(time.monotonic()-began)
        if delay>0 and len(results)<78:time.sleep(delay)
    print('Checked',len(results),'of78',flush=True)


if __name__=='__main__':main()
