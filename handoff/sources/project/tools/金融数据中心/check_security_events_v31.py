"""Independent date grid for exchange events versus supplier quote keys. Never relabel a quote."""
from check_watch_inputs_dec16 import SRC,PINS as FROZEN
from study_v31 import M,Path,PINS,pin,check,read,study
from diagnostic_v31 import source
from review_amounts import clean
from center import O
from datetime import datetime

PRIOR=M/'V3.1研究输入/2586b45737e1b9d0/短线代码差异逐项核对.json'
SNAP=SRC/'short.json'
PINS.update({PRIOR:'2448b03312c6209f9458b3cc081af20619c4c5876abfa7b60013b8bd6b9ad5c5',SNAP:FROZEN['short']})


def prepare(db):
    source(db,PRIOR,'短线异动与行情日期','mapped')
    q=db.execute
    prior=read(PRIOR)
    for url,old,new,day in q('select distinct evidence,old_symbol,new_symbol,effective_day from mapped').fetchall():
        if 'nasdaqtrader.com' not in url:
            continue
        p=O/'01_原始数据源/交易所官方数据'/(url.split('=')[-1].upper()+'.html')
        pin(p,prior['pins'][str(p)])
        text=' '.join(clean(p.read_text(encoding='utf-8-sig')).split())
        marker='Marketplace Effective Date:'
        when=text.split(marker,1)[1][:32].replace('Monday, ','').strip()
        check(when.startswith('December '+str(int(day[-2:]))+', 2026') and old in text.split(marker)[0]
              and new in text.split(marker)[0],old)
    snap=read(SNAP)
    inputs={Path(k).name:Path(pin(Path(k),h)) for k,h in snap['sources'].items() if k.endswith(('.csv','.csv.json'))}
    q('create temp table cal(d varchar,received varchar)')
    files=[]
    for d in snap['meta']['signal_days']:
        p=inputs[d+'.csv']
        meta=read(inputs[d+'.csv.json'])
        check(meta['sha256']==PINS[p] and meta['received']==snap['meta']['received'][d]
              and datetime.fromisoformat(meta['received'])<datetime.fromisoformat(snap['meta']['clock']),'delivery')
        files.append(str(p))
        q('insert into cal values (?,?)',[d,meta['received']])
    q("""create temp table detail as select m.symbol,m.old_symbol,m.new_symbol,m.effective_day,m.event_kind,
         cal.d,cal.received,q.volume,q.lastupdated,m.evidence,
         case when q.ticker is null then 'ABSENT'
            when cal.d>=effective_day and m.symbol=old_symbol then 'OLD_KEY_AFTER_EFFECTIVE'
            when cal.d<effective_day and m.symbol=new_symbol then 'NEW_KEY_BEFORE_EFFECTIVE'
            when q.volume::bigint=0 then 'NO_VOLUME' else 'KEY_ONLY' end disposition,
         q.ticker is not null present,list_contains(m.quote_days,d) listed,false as rekey
         from mapped m cross join cal left join read_csv(?,all_varchar=true,filename=true) q
         on q.ticker=m.symbol and q.date=d and ends_with(q.filename,d||'.csv')""",[files])
    check(q("""select count(*),count(distinct (symbol,d)),countif(present is distinct from listed),
        countif(rekey) from detail""").fetchall()==[(143,143,0,0)],'crosscheck')
    mismatch=[list(x) for x in q("""select symbol,d from detail where disposition='OLD_KEY_AFTER_EFFECTIVE'
                 and volume::bigint>0 order by d,symbol""").fetchall()]
    check(len(mismatch)==6 and len({x[0] for x in mismatch})==4,'disputed keys')
    return dict(grid=143,post_event=mismatch,summary=dict(q('select disposition,count(*) from detail group by 1').fetchall()),
                transferred=0),[('异动逐日键核对','detail','symbol,d')]


if __name__=='__main__':
    study(__file__,'旧代码生效日冲突复验','逐日比对公告和快照。冲突仅表示记录归属待核，不判价格错误，不修改原件。',prepare,'07')
