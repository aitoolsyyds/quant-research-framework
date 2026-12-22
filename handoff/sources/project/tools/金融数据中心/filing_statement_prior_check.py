"""Independently reconcile historical use edges to the primary SEC HTML and signed column controls."""
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal
import re,html
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_statement_prior import TRACE,REPORT,POLICY as BASE,SCOPE
from filing_flow_links import USES
from filing_flow_patterns import ROWS
from symbol_documents import parse
from filing_flow_statement import Reader
SCRIPT=Path(__file__)
OUT=WORK/'实际引用与主表回查'/sha(SCRIPT)[:16]
PROOF=OUT/'独立复查.json'
POLICY=dict(BASE,独立验收='从原始完整报送重新识别主件、按显示行及手工列位置复核，并用历史引用表双向清点证券月、字段、序号、原始值和申报号。')
# ordinal, physical row, 1-based amount column, hand-transcribed visible cell, monetary exponent
CELLS=[
 (94,710,4,13787,3),(95,766,4,9820,3),(214,174,1,-23,3),(75,48,1,10157,3),(76,42,1,10912,3),
 (24,84,1,-31,3),(25,85,1,-10,3),(151,616,4,-890,3),(153,80,1,187,3),(154,79,1,-610,3),
 (155,80,3,-617,3),(296,128,1,734,0),(249,90,1,5430,3),(250,83,1,10194,3),
 (251,220,1,22542,3),(252,213,1,40602,3),(253,81,1,5024,3),(254,74,1,8667,3),
 (90,432,4,11497,3),(156,84,1,404746,0),(157,81,1,648427,0),(152,790,4,-1386,3),
 (270,363,4,-207119,0),(283,105,1,-144,3),(273,782,4,'284.1',6),(274,781,4,'358.2',6),
 (160,91,1,912,3),(161,92,1,141,3),(162,90,1,1053,3),(280,85,1,937,3),(281,86,1,605,3),(282,84,1,1542,3),
 (60,269,1,106938,3),(61,270,1,62388,3),(107,124,1,18400,3),(108,126,1,7786,3),
 (131,207,1,220,3),(132,208,1,230,3),(133,206,1,450,3)]
def numeric(s):
    s=s.replace('—',' 0 ').replace('–',' 0 ').replace('$',' ').replace(',','')
    s=re.sub(r'\(\s*(\d+(?:\.\d+)?)\s*\)',r' -\1 ',s)
    return [Decimal(word) for word in s.split() if re.fullmatch(r'-?\d+(?:\.\d+)?',word)]
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='6b86221ca188e60b585c9dca0064ce178f12edaa1a8c1643d42d781a797bca3b' and
      sha(TRACE)=='34e443ce0dfb7c0da849501397497d64577f7617affe5fb6e87ec66bd72426a7','主表前件')
    trace=read(TRACE);src=read(REPORT);ts=read(SCOPE)['tasks'];active=set(trace['pending'])
    expected={n:(j,c,Decimal(v),10**p) for n,j,c,v,p in CELLS}
    with connect() as db:
        db.read_parquet(str(USES)).create_view('u');db.read_parquet(str(ROWS)).create_view('r')
        data=db.execute("""select u.acc,u.ticker,u.dimension,u.date,u.reportperiod,u.item,u.ar,u.security_id,u.observation_date,u.ordinal
             from u join r using(ticker,dimension,date,reportperiod,item) where r.priority is not null""").fetchall()
    history=Counter(r for r in data if r[0] in active)
    check(set(r[0] for r in history)==set(src['results']) and sum(history.values())==135,'使用分母')
    seen=defaultdict(set);states=Counter();used=Counter();union=set()
    for k,record in src['results'].items():
        t=ts[k];ref=trace['docs'][k]['ref']
        header,texts=parse(t,ref)
        check(all(header['checks'][s] for s in ('cik','accession','primary','filed','form','bytes')),'申报引用')
        pos=header['docs'][header['primary'][0]]['position']
        block=Path(ref['path']).read_bytes().split(b'<DOCUMENT>')[pos]
        raw=block.split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0].decode()
        reader=Reader();reader.feed(raw);reader.close()
        page=texts[header['primary'][0]].casefold()
        for j,row in record['rows'].items():
            check(reader.rows[int(j)]==row['text'] and row['text'].casefold() in page,'行')
        for v in record['cases']:
            n=v['ordinal'];j,col,manual,mult=expected.pop(n);f=trace['fields'][n]
            check(f['acc']==k and f['key'][3]==t['reportDate'] and f['uses']==v['uses'] and
               numeric(reader.rows[j])[col-1]==manual and Decimal(v['shown'])==manual*mult and record['scale']==mult,'原金额')
            if n in (151,152):kind='QUARTER_ANNUAL_CONFLICT'
            elif n==296:kind='PRIOR_ISOLATED_CORRECTION'
            elif n in (154,155,270):kind='PRESENTATION_AR'
            else:kind='SHOWN_AR'
            check(v['state']==kind,'状态')
            if kind in ('SHOWN_AR','PRESENTATION_AR'):
                sign=-1 if kind=='PRESENTATION_AR' else 1
                check(Decimal(v['economic'])==f['ar']==manual*mult*sign,'方向')
            states[kind]+=1
            if f['uses']:used[kind]+=1
            for use in f['uses']:
                check(history.pop((k,*f['key'],f['ar'],*use),0)==1,'复算链')
                key=tuple(use[:2]);union.add(key);seen[kind].add(key)
    check(not expected and not history and len(union)==97 and states==src['states'] and sum(used.values())==30,'完整')
    result=dict(snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),
       fields=dict(states),used=dict(used),reads=135,months=len(union),usage_hash=sha(USES),rows_hash=sha(ROWS),
       by_state={k:[list(a) for a in sorted(v)] for k,v in seen.items()},eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),used);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
