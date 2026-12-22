"""Manual-only B04 gap audit. Never exports securities, values or signals."""
import json
from pathlib import Path
from collections import Counter
import pyarrow.parquet as pq
import receipt as r,coverage02,read_guard,journal,formula,clocks,share_units as u
from audit02 import check
PINS={'current-21c52614a50fa1fb3e0c':'c97ed710c73952b8aacbd92b8bd8f4bffd985bd3dfdc76b31d0ffb8c3fbb8c6a',
'historical-101e14f2eeeea0c458f8':'ac2dd274dccad430a111d7f28c853c3e37be1780019264322d076107c253a8dc'}
BACK='eebe50d39191c4b6d10ba020539e4471773633d956e2b5494af3f1ff942df3ed'
VOLUME='2db7bc9bbabd7e6e44b9faa2d28a02e97f1a636c53965b334ac846af0778a2c8'
def load(path,key):
    data=r.raw_file(r.ROOT,path,64<<20)
    check(r.sha(data)==key,'digest')
    return r.parse(data)
def disposition(q,scope,line):
    rule='momentum_12_1' if line=='long' else 'roc10_trend'
    check(q['scope']==scope and q['lane']==line and q['market']=='XNAS' and q['share_class']=='common stock','identity')
    check(q['method']==json.loads(json.dumps(formula.config(rule))),'definition')
    check(q['assessment']=='not_issued' and all(v is False for v in q['permissions'].values()),'permission')
    check(q['no_candidates_result'] is False and not q['sources_for_ranking'] and q['holding']==q['exit']=='unknown','status')
    check(all(q[k] is None for k in ('candidate_count','actual_expiry','effective_from','first_received_at','actual_signal_at','qualified_universe_count','release_id','withdrawn_at')),'unavailable')
    check(q['eligibility_documented_for_selection']==0,'selection')
    if scope=='current':check(q['returns_read'] is False and q['quoted_prices_read'] is False,'boundary')
def audit():
    journal.check()
    cache={}
    files={}
    def bind(items):
        for name,pin in items.items():
            f,_=coverage02.source(name,pin,cache)
            files[name]=f
    back=load('Data/readback-risk-v2-01.json',BACK)
    check(not any(back[k] for k in ('historical_picks','automatic_refresh','current','holding')),'scope')
    bind(back['source_inputs'])
    vol=load('Data/volume-check.json',VOLUME)
    bind(vol['inputs'])
    check(vol['tradeability_proven'] is False,'no execution')
    events=[e for e in journal.history() if e['task']==back['receipt']['task']]
    check(len(events)>=5 and all(e['code']['rules.py']=='4476c26c4451e430642332caf6435a4a5d4543fbc5a1f130ea2edb865fd10093' for e in events),'events')
    out={}
    for slug,key in PINS.items():
        base='Data/assessment/'+slug+'/'
        m=load(base+'manifest.json',key)
        scope=m['scope']
        check(m['status']=='not_issued' and m['allowed_uses']==['local_gap_review'] and not any(m['permission'].values()),'gap only')
        bind(m['inputs'])
        docs={name:load(base+name,pin) for name,pin in m['files'].items()}
        for line in ('long','short'):
            q=docs[line+'.json']
            disposition(q,scope,line)
            check(q['permissions']==m['permission'],'same scope')
            if scope=='current':continue
            check(q['keys_sha256']==m['files'][line+'-keys.json'],'ownership')
            records=docs[line+'-keys.json']['records']
            check(len(records)==len({x['id_sha256'] for x in records}) and all(x['eligible'] is False and not x.get('qualified_for_selection') for x in records),'keys')
            ids={x['id_sha256'] for x in records if x.get('prior_single')}
            out[line]=verify_volume(files,line,ids,back['volume'][line])
            v=vol['lines'][line]
            check(v['original_and_wire_digest']==out[line]['wire'] and v['unit']==u.ADJUSTED and
                  v['signal_qualified']==0 and v['eligible_as_raw_shares'] is False,'wire hash or scope')
    read_guard.verify()
    return dict(volume=VOLUME,manifests=PINS,readback=BACK,old_task=back['receipt']['task'],summary=out,dependencies=len(cache),issued=0,assessed=4,rank=False,current=False,signal=False,units=r.sha(Path('share_units.py').read_bytes()),program=r.sha(Path(__file__).read_bytes()))
def verify_volume(files,line,ids,report):
    def file(suffix):
        [f]=[v for k,v in files.items() if k.endswith(suffix)]
        return f
    obs='2020-10-30' if line=='long' else '2020-11-25'
    cal=clocks.schedule()
    days=list(clocks.inputs(dict(line=line,**clocks.window(line,obs,cal)),cal))
    rows=pq.read_table(file('月末诊断.parquet' if line=='long' else '每日诊断.parquet'),columns=['sid','ticker_hint'],filters=[('d','=',obs)]).to_pylist()
    index={r.sha(x['sid'].encode()):x['ticker_hint'] for x in rows if r.sha(x['sid'].encode()) in ids}
    check(set(index)==ids and len(ids)==report['old_numeric'],'prior pool')
    values={}
    for yr in sorted({d[:4] for d in days}):
        table=pq.read_table(file('frequency=1D/year='+yr+'/data_0.parquet'),columns=['date','ticker','volume'],filters=[('date','in',[d for d in days if d.startswith(yr)])],use_threads=False)
        for x in table.to_pylist():
            k=(x['date'],x['ticker'])
            check(k not in values,'duplicate')
            values[k]=x['volume']
    affected={}
    scientific=[]
    wire=[]
    counts=Counter()
    for sid,ticker in index.items():
        for day in days:
            text=values[(day,ticker)]
            value=u.shares(text,u.ADJUSTED)
            wire.append([sid,day,text,format(value,'f'),u.ADJUSTED])
            if 'e' in text.lower():
                check(value>0 and u.shares(format(value,'f'),u.ADJUSTED)==value,'roundtrip')
                scientific.append([sid,day,r.sha(text.encode()),r.sha(format(value,'f').encode())])
            state='zero' if not value else 'integer' if value==value.to_integral_value() else 'fractional'
            counts[state]+=1
            if state!='integer':affected.setdefault(sid,[]).append([day,state])
    check(counts==report['volume_cells'],'cells')
    check(affected==report['diagnostic_id_keys'],'wrong attribution')
    sci_keys=len({x[0] for x in scientific})
    check((len(scientific),sci_keys)==((0,0) if line=='long' else (11,1)),'scientific')
    digest=r.sha((json.dumps(sorted(wire),ensure_ascii=False,separators=(',',':'))+'\n').encode())
    return dict(wire=digest,scientific=len(scientific),scientific_keys=sci_keys,original_and_fixed_digest=r.sha(json.dumps(sorted(scientific)).encode()),keys=len(ids),cells=sum(counts.values()),fractional=counts['fractional'],zero=counts['zero'],affected=len(affected),required=len(days))
if __name__=='__main__':
    with r.shared(),read_guard.capture():
        out=audit()
        b=json.dumps(out,sort_keys=True,indent=2).encode()
        path=Path('01-b04-'+r.sha(b)[:16]+'.json')
        if not path.exists():
            with path.open('xb') as f:f.write(b)
        check(path.read_bytes()==b,'readback')
        print(path,r.sha(b),out['summary'],out['dependencies'])
