"""Old and new archive differences, kept separate from late update markers and from historic first availability."""
from source02 import *
VERSION=ADM/'quality-v2.1-r1/市场时间版本影响/f77ecb862612259e'
def audit_versions(db,src,lane,times,inside,records):
    index=src.read(VERSION/'全表时点.json','dbae4bc80dfda21ea8816316ff48fc556658d84e9ac816a4697a1bd42697dc55')
    spec=src.read(VERSION/'范围.json',index['binding'])
    require(spec['eligible'] is False and spec['first_known'] is None,'review clock change')
    src.pin(PROJECT/'tools/金融数据中心/market_timing.py',spec['program'])
    start=times['input_sessions'][0]
    cutoff=times['cutoff'][:10]
    summary={}
    for name in ['stocks','actions']:
        cfg=spec['tables'][name]
        src.pin(ROOT/cfg['old_file'],cfg['old_sha256'])
        src.pin(disk(cfg['new_file']),cfg['new_sha256'])
        needed=cfg['fields']
        require(needed==(['open','high','low','close','volume','closeadj','closeunadj','lastupdated'] if name=='stocks' else ['value']),'order')
        parts=[]
        for y in range(int(start[:4]),int(cutoff[:4])+1):
            require(y in (2019,2020),'range')
            p=VERSION/name/('year='+str(y))/'回读.json'
            proof=src.read(p,onlypin(index,p))
            require(proof['binding']==index['binding'] and proof['eligible'] is False,'part')
            parts.append(str(src.pin(p.with_name('版本影响.parquet'),proof['digest'])))
        cols='ticker,date,revision,field_mask,timing,exposure,vendor_first_available,eligible'
        if name=='stocks':
            table(db,'ver',parts,cols,
                'where date in (select day from needed_dates) and ticker in (select ticker from required where not outlier)')
            require(db.execute('select count(*)=count(distinct (ticker,date)) from ver').fetchone()[0],'version collision')
            counts=db.execute('''select count(*),countif(v.ticker is null),countif(w.copies=0 and v.revision<>'OLD_ONLY') from win w
               join required r using(sid) left join ver v on r.ticker=v.ticker and w.day=v.date
               where wanted and (w.copies>0 or v.ticker is not null)''').fetchone()
            require(not counts[1] and not counts[2],'missing version comparison')
        else:
            table(db,'ver',parts,cols+',action,name,contraticker,contraname',
                'where date between ? and ? and ticker in (select ticker from required where not outlier)',[start,cutoff])
            # Check the full direct-key event multiset. A reversal or addition can have the same count.
            diff=db.execute("""with events as (select a.ticker, a.day, a.action, a.name, a.contraticker, a.contraname
                    from actions a join required r using(ticker) where not r.outlier),
                compared as (select ticker, date, action, name, contraticker, contraname from ver where revision<>'OLD_ONLY')
               select count(*) from ((select * from events except all select * from compared)
                   union all (select * from compared except all select * from events))""").fetchone()[0]
            require(diff==0,'event version identity')
        perkey=defaultdict(Counter)
        for sid,d,state,mask,vendor,eligible in db.execute('''select r.sid,v.date,v.revision,v.field_mask,v.vendor_first_available,v.eligible
                                from ver v join required r using(ticker) where not r.outlier''').fetchall():
            require(sid in inside and vendor is None and not eligible,'first availability must be reassessed')
            require(state in ('OLD_ONLY','NEW_ONLY','CHANGED','UNCHANGED'),'unknown flag')
            row=perkey[sid]
            row[state]+=1
            if state=='CHANGED':
                require(mask and len(mask)==len(needed) and not set(mask)-set('01'),'field mask')
                for i,k in enumerate(needed):
                    if mask[i]=='1':row[k]+=1
            else:require(mask is None,'unmapped mask')
        stats=Counter()
        tally=Counter()
        for sid in inside:
            row=perkey[sid]
            target=records[sha(sid.encode())]
            target.setdefault('archive_delta',{})[name]=dict(row)
            relevant=('closeadj' if lane=='long' else 'close') if name=='stocks' else 'value'
            delta=bool(row[relevant] or row['OLD_ONLY'] or row['NEW_ONLY'])
            for k,b in [('changed_keys',delta),('changed_in_old_screen',delta and target['input_screen']),
                ('any_field_changed',bool(row['CHANGED'])),('removed',bool(row['OLD_ONLY'])),('new',bool(row['NEW_ONLY']))]:
                stats[k]+=int(b)
            if name=='stocks':
                prices=target['prices']
                stats['late_marker_without_price_delta']+=int(bool(prices['later_update']) and not delta)
                stats['different_rule_fields_without_delta']+=int(bool(prices['reconciled'].get('different')) and not delta)
            tally.update(row)
        summary[name]=dict(impact=dict(stats),cells=dict(tally),first_availability=None)
    return summary
def onlypin(index,p):
    return one(h for k,h in index['parts'].items() if disk(k)==p)
