"""Independent reconciliation. Only projected 2019/2020 inputs; no targets, scores or lists."""
import pyarrow.parquet as pq
from decimal import Decimal
from datetime import date
from collections import Counter
import math,json
import personal as h,receipt as r,clocks,formula,filing,journal
from personal import ensure
def only(items):
    values=list(items)
    ensure(len(values)==1,'expected unique attribution')
    return values[0]
def run():
    p,m,rows,refs,plan=h.envelope({})
    def path(end):
        return only(f for name,(f,_) in refs.items() if name.endswith(end))
    def fetch(end,columns,filters):
        table=pq.read_table(path(end),columns=columns.split(),filters=filters,use_threads=False)
        return table.to_pylist()
    def obj(end):
        return r.parse(path(end).read_bytes())
    sec,verified=filing.read()
    ensure(sec['state']=='fields_only' and sec['sha256']==plan['sources']['sec'],'filing')
    reports=obj('/sec/releases/'+sec['batch_id']+'/fields.json')['records']
    ensure([x['symbol'] for x in rows]==plan['scope']==[x['symbol'] for x in reports] and len(rows)==2,'fixed pair')
    cal=clocks.schedule()
    diag={line:obj('/'+line+'.json')['keys'] for line in ('long','short')}
    total=0
    for issuer,report in zip(rows,reports,strict=True):
        symbol=issuer['symbol']
        ensure(issuer['record_key']==report['identity_key'] and issuer['sec_reference']==report['accession']
            and issuer['issuer']==report['issuer'] and issuer['cik']==report['cik'] and not issuer['continuous_membership'],'SEC key')
        master=only(x for x in fetch('master.parquet','ticker security_id permaticker cik issuers classes cik_size',
               [('price_role','=','stocks')]) if x['cik'] and x['cik'].isdigit() and int(x['cik'])==int(report['cik']))
        sid=master['security_id']
        vendor=master['permaticker']
        ensure(master['ticker']==symbol and master['issuers']==master['classes']==master['cik_size']==1,'master')
        ensure(r.sha(sid.encode())==issuer['id_sha256'] and r.sha(vendor.encode())==issuer['permanent_vendor_key_sha256'],'permanent key')
        ticker=only(fetch('tickers/20261213-r1/data.parquet','currency ticker',[('permaticker','=',vendor),('table','=','stocks')]))
        ensure(ticker==dict(currency='USD',ticker=symbol),'currency')
        for line in ('long','short'):
            rec=issuer['lines'][line]
            spec=plan['lines'][line]
            observed=spec['observation']
            window=clocks.window(line,observed,cal)
            days=list(clocks.inputs(dict(line=line,**window),cal))
            lock=window['signal'][:10]
            ensure(rec['planned_lock']==window['signal'] and rec['input_sessions']==days and rec['observation']==observed,'sessions')
            ensure(len(days)==spec['required']==rec['full_ohlcv_check'] and rec['volume_positive'],'coverage')
            ensure(not rec['eligible'] and rec['natr14']=='unknown' and rec['hold']==rec['exit']=='undetermined'
                   and all(rec[k] is None for k in ('historical_available_at','historical_first_received_at','first_public_at','signal_available_at')),'no decision')
            key=only(x for x in diag[line] if x['id_sha256']==issuer['id_sha256'])
            ensure(key['scope']=='observation' and key['prices']['strict_window_diagnostic'] and not key['eligible'],'original pool')
            frozen=only(fetch('开发段固定名单.parquet','ticker outlier',[('lane','=',line),('sid','=',sid),('d','=',date.fromisoformat(observed))]))
            ensure(frozen==dict(ticker=symbol,outlier=False),'frozen owner')
            segment=only(fetch('periods.parquet','ticker symbol_hint venue_evidence known_from eligible valid_from valid_to',
                [('security_id','=',sid),('valid_from','<=',lock),('valid_to','>',days[0])]))
            ensure(segment['ticker']==segment['symbol_hint']==symbol and segment['venue_evidence']=='LAST_VENUE_ONLY'
                   and segment['known_from']=='' and segment['eligible']=='NO' and segment['valid_from']<=days[0] and segment['valid_to']>lock,'segment')
            bars=[]
            events=[]
            for year in sorted({d[:4] for d in days+[lock]}):
                bars.extend(fetch('frequency=1D/year='+year+'/data_0.parquet','date open high low close volume closeadj lastupdated',
                    [('ticker','=',symbol),('date','in',days)]))
                events.extend(fetch('frequency=event/year='+year+'/data_0.parquet','date action value',
                    [('ticker','=',symbol),('date','>=',days[0]),('date','<=',lock)]))
            bars.sort(key=lambda b:b['date'])
            ensure([b['date'] for b in bars]==days,'date coverage')
            ensure(h.digest_rows([list(x.values()) for x in bars])==rec['sha256_input_rows'],'price hash')
            ensure(h.digest_rows(sorted(list(x.values()) for x in events))==rec['sha256_event_rows'],'event hash')
            ensure(all(x['action'] in ('dividend','split') and x['value'] for x in events),'events')
            counts=dict(Counter('cash_distribution' if x['action']=='dividend' else 'split' for x in events))
            ensure(counts==key['events']['categories']==rec['observed_events'],'event categories')
            for bar in bars:
                op,hi,lo,cl,vol,adj=(Decimal(bar[k]) for k in 'open high low close volume closeadj'.split())
                ensure(all(x.is_finite() and x>0 for x in (op,hi,lo,cl,vol,adj)) and lo<=min(op,cl)<=max(op,cl)<=hi,'OHLCV')
            ensure(sum(b['lastupdated']>lock for b in bars)==rec['updates_after_lock'],'revisions')
            daily=line=='short'
            rule='roc10_trend' if daily else 'momentum_12_1'
            basis=formula.BASIS[rule]
            ensure(spec['field']==rec['basis']==basis and rec['unit']=='ratio' and rec['rule']==spec['rule'],'unit')
            a,b,_,_,unit=formula.RULES[rule]
            first,last=bars[0][basis],bars[-1][basis]
            ratio=formula.evaluate(rule,{a:last,b:first},unit,basis)
            ensure(format(ratio,'.10f')==rec['snapshot_ratio'],'arithmetic')
            col='roc_raw' if daily else 'momentum_raw'
            old=only(fetch('每日诊断.parquet' if daily else '月末诊断.parquet','x y '+col,[('sid','=',sid),('freq','=',line),('d','=',observed)]))
            ensure(old['x']==float(first) and old['y']==float(last) and math.isclose(old[col]/(100 if daily else 1),float(ratio),abs_tol=1e-11,rel_tol=1e-10),'frozen arithmetic')
            total+=len(days)
    ensure(total==m['summary']['expected_points']==46,'denominator')
    h.recheck(refs)
    return dict(batch_id=p['batch_id'],sha256=p['sha256'],entry=h.ENTRY,checks=4,points=total,sources=len(refs),
          payload=m['files']['checks.json'],program=h.versions(),rank=False,current=False,positions=False)
if __name__=='__main__':
    with r.shared():
        journal.check()
        proof=run()
        data=json.dumps(proof,sort_keys=True,indent=2).encode()
        dest=h.HERE/('audit-'+proof['batch_id']+'-'+r.sha(data)[:12]+'.json')
        if not dest.exists():
            with dest.open('xb') as f:f.write(data)
        ensure(dest.read_bytes()==data,'readback')
        print(dest.name,r.sha(data))
