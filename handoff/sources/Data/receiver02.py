"""Validate the installed 01 v3.3 observation and quantify the exact volume contract gap. No scoring."""
from windowproof02 import *
from decimal import Decimal,InvalidOperation
import argparse
ARCHIVE=DATA/'assessment/historical-101e14f2eeeea0c458f8'
HIST='ac2dd274dccad430a111d7f28c853c3e37be1780019264322d076107c253a8dc'
F=MVP/'Framework'
RECEIPT='c0cb360261fec51bf0a2d2b8b650c65c48d86f75b1458b960b5302cbfeecfc98'
BROWSER='256f54a82af5bb3ad455cc17b1a7820a0e3658148488fe423224ca3424fbcd31'
RISK_V2='e86c3a1975464011b88a45a3f334bbdbbb365ed1f499002b54359ea11cf63593'
EVENTS=['c9f4f0497611fe8019569c799d5947b296317a46ad8003fa153ac907aee9451c',
'd1eaf4d6b8deb23c2252dbc093e9f74c220e889ec2dec75eb1e60fd321b3cb3a',
'97b3087b7979b6f7d6c36f1a6231b1384cb4f8df68719afb1c9169ea3c96b88b',
'7291fde54861e99a0d46611edbe3e02423f45e77a0aad671310de459ff63087e',
'002ae77f541678207fb6cdb724fbcb8212a8ba2d3ad7223ec095c5ba935d858f']
def readback(src):
    src.code('receiver02.py')
    rev=src.read(DATA/'risk-evidence-v2.json',RISK_V2)
    prog=src.read(F/'01-risk-receipt-688a8b350737b10d.json',RECEIPT)
    ui=src.read(F/'01-browser-history-688a8b350737b10d.json',BROWSER)
    require(ui['task']==prog['task'] and ui['code']==prog['program'],'program')
    risk=ui['risk']
    require(risk=={k:v for k,v in prog.items() if k not in ('task','refresh','program','version')},'reception')
    require(risk['state']=='arithmetic_only' and risk['evidence']==RISK_V2 and risk['sources']==len(rev['inputs'])==73 and
         not any(risk[k] for k in ('rank','current','positions','numeric_display','signal')),'risk limits')
    audit=src.read(F/'01-risk-check-052e65679ccbd1ad.json',risk['audit'])
    require(audit['evidence']==RISK_V2 and audit['lines']==risk['lines'] and audit['controls']==32,'independent audit')
    require(all(h['selection']=='unavailable' and h['review'] is None for h in ui['history'].values()),'no approved package')
    require(len(prog['refresh'])==2 and len(ui['checked'])==3,'manual checks')
    checks=prog['refresh']+ui['checked']
    seen={}
    for h in EVENTS:
        r=src.read(F/'events'/(h+'.json'),h)
        require(r['task']==ui['task'] and r['status']=='verified' and r['trigger']=='manual' and
          r['version_key']==prog['version'] and r['code']==ui['code'] and r['risk_review']==risk and r['research_meta']==ui['history'],'event conflict')
        seen[r['checked']]=h
    require(sorted(seen)==sorted(checks) and len(seen)==5,'event set')
    for name,h in prog['program'].items():
        require(Path(name).name==name,'source')
        src.pin(F/'events/versions'/h,h)
    require(prog['program']['rules.py']=='4476c26c4451e430642332caf6435a4a5d4543fbc5a1f130ea2edb865fd10093','receiver snapshot')
    rules=(F/'events/versions'/prog['program']['rules.py']).read_text()
    require("type(item['volume']) is int and item['volume']>0" in rules and 'copy_negate' in rules and 'prec=34' in rules,'field mapping')
    return dict(task=ui['task'],version=prog['version'],presentation=ui['observed'],manual=2,browser=3,events=seen,audit=risk['audit'],
       rules=prog['program']['rules.py'],risk_summary=risk,history=ui['history'],scope='local tests only')
def quality(x):
    if x is None or x=='':return 'missing'
    try:d=Decimal(x)
    except InvalidOperation:return 'invalid'
    if not d.is_finite() or d<0:return 'invalid'
    if d==0:return 'zero'
    return 'integer' if d==d.to_integral_value() else 'fractional'
def volumes(src,db,lane,stage,files):
    record=src.read(ARCHIVE/(lane+'-keys.json'),stage['files'][lane+'-keys.json'])
    meta=src.read(ARCHIVE/(lane+'.json'),stage['files'][lane+'.json'])['observations']
    base={q['id_sha256']:q for q in record['records'] if q.get('prior_single')}
    need=meta['required_price_days']
    table(db,'expected',Z/'开发段固定名单.parquet','sid,ticker','where lane=? and d=? and not outlier',[lane,DATES[lane]])
    data=db.execute('''select sid,date,volume from expected join read_parquet(?) using(ticker)
      where date in (select unnest(?)) order by sid,date''',[files,need]).fetchall()
    ds={e:{} for e in base}
    for sid,d,v in data:
        k=sha(sid.encode())
        if k not in ds:continue
        require(d not in ds[k],'duplicate bar')
        ds[k][d]=quality(v)
    require(len(base)==meta['denominator']['single'] and all(list(items)==need for items in ds.values()),'source window')
    exceptions={}
    tally=Counter()
    cells=Counter()
    for k,items in ds.items():
        states=set(items.values())
        cells.update(items.values())
        if states=={'integer'}:tally['positive_whole_only']+=1
        else:
            exceptions[k]=[[day,status] for day,status in items.items() if status!='integer']
            for state in states-{'integer'}:tally[state]+=1
        if 'fractional' in states and 'zero' not in states:tally['fractional_without_zero']+=1
        if 'zero' in states and 'fractional' in states:tally['fractional_and_zero']+=1
    require(tally['positive_whole_only']+len(exceptions)==len(base) and tally['zero']==(0 if lane=='long' else 4),'identity')
    require(not cells['missing'] and not cells['invalid'],'additional bar anomaly')
    info=dict(old_numeric=len(base),required_sessions=len(need),volume_cells=dict(cells),affected=dict(tally),
      unsuitable_for_integer_contract=len(exceptions),unverified_for_signal=len(base),qualified_for_ranking=0,
      unit='split-adjusted volume exactly as archived; decimal values cannot be rounded to meet positive integer schema',
      diagnostic_id_keys=exceptions)
    return info
def main(save):
    personal_checks()
    src=Sources()
    stage=src.read(ARCHIVE/'manifest.json',HIST)
    seen=readback(src)
    cfg,sessions,dm,dp,files,times,_=get_sources(src)
    db=duckdb.connect(':memory:',config={'threads':1,'memory_limit':'400MB','max_temp_directory_size':'0B','temp_directory':str(DATA/'tmp')})
    try:
        info={lane:volumes(src,db,lane,stage,files[-2:] if lane=='long' else files[-1:]) for lane in DATES}
    finally:db.close()
    print({k:{n:w for n,w in t.items() if n in ('affected','volume_cells','unsuitable_for_integer_contract')} for k,t in info.items()})
    values=dict(schema='02-receiver-v3.3-check/1',source_inputs=src.pins,receipt=seen,volume=info,
       scope='historical data quality only. Decimal adjusted volume is a mapping issue and not necessarily an erroneous observation.',
       current=False,historical_picks=False,holding=False,automatic_refresh=False)
    dest=DATA/'readback-risk-v2-01.json'
    verify_sources(src.pins)
    with locked(MVP,True):
        if save and not dest.exists():put(dest,encode(dict(values,checked=utc())))
        if dest.exists():
            doc=json.loads(dest.read_bytes())
            doc.pop('checked')
            require(doc==values,'record drift')
            print('readback',digest(dest),len(src.pins))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--record',action='store_true')
    main(p.parse_args().record)
