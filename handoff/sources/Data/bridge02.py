"""Reconcile the receiver's independent B04 check at the same ID, date, unit and source-string digests."""
from volume02 import *
from copy import deepcopy
PROOF='6a65f5877f19294221fb7af08b653cb7682b1ddd311e292975123f4784617de7'
WIRE='2db7bc9bbabd7e6e44b9faa2d28a02e97f1a636c53965b334ac846af0778a2c8'
CURRENT_PROOF='c97ed710c73952b8aacbd92b8bd8f4bffd985bd3dfdc76b31d0ffb8c3fbb8c6a'
def convert_check(db,lane,a,b,files,scope):
    dates=b['dates']
    selected={x['id_sha256'] for x in scope['records'] if x.get('prior_single')}
    table(db,'keys',Z/'开发段固定名单.parquet','sha256(sid) h,ticker','where lane=? and d=? and not outlier',[lane,DATES[lane]])
    rows=db.execute("""select h,date,volume from read_parquet(?) join keys using(ticker)
       where date in (select unnest(?)) and h in (select unnest(?)) order by h,date""",[files,dates,sorted(selected)]).fetchall()
    digest_items=[]
    ex=[]
    counts=Counter()
    changed=set()
    for h,day,v in rows:
        normalized=wire(v)
        digest_items.append([h,day,v,normalized,UNIT])
        if 'e' in v.lower():ex.append([h,day,sha(v.encode()),sha(normalized.encode())])
        counts[quality(v)]+=1
        if quality(v)!='integer':changed.add(h)
    def match(data):return sha(json.dumps(sorted(data)).encode())
    require(sha(encode(digest_items))==b['original_and_wire_digest'],'full volume digest')
    require(a==dict(scientific=len(ex),scientific_keys=len(set(r[0] for r in ex)),keys=len(selected),
       original_and_fixed_digest=match(ex),cells=len(rows),zero=counts['zero'],fractional=counts['fractional'],affected=len(changed),
       required=len(dates)),'01 exponent binding or other cells')
    if ex:
        wrong=deepcopy(ex)
        wrong[0][0]=next(h for h in sorted(selected) if h!=wrong[0][0])
        require(len(wrong)==len(ex) and match(wrong)!=a['original_and_fixed_digest'],'owner test')
        wrong=deepcopy(ex)
        wrong[0][1]=ex[1][1]
        require(match(wrong)!=a['original_and_fixed_digest'],'date test')
        wrong=deepcopy(ex)
        wrong[0][3]=wrong[0][2]
        require(match(wrong)!=a['original_and_fixed_digest'],'value test')
    return dict(checked_keys=len(selected),decimal_cells=len(rows),exponent_cells=len(ex),joint_exponent_proof=match(ex),
             owner_date_value_controls=3 if ex else 0,positive_including_fractional=b['positive_exact_decimal_keys'],
             tiny_adjusted_quantity_keys=b['below_one_unit_keys'],rank=False,raw_volume_verified=False)
def main():
    personal_checks()
    src=Sources()
    for name in ['volume02.py','receiver02.py','bridge02.py']:src.code(name)
    proof=src.read(F/'01-b04-6a65f5877f192942.json',PROOF)
    parent=src.read(DATA/'readback-risk-v2-01.json',AFTER)
    data=src.read(DATA/'volume-check.json',WIRE)
    folders={ARCHIVE:HIST,DATA/'assessment/current-21c52614a50fa1fb3e0c':CURRENT_PROOF}
    for p,pin in folders.items():
        doc=src.read(p/'manifest.json',pin)
        require(proof['manifests'][p.name]==pin and doc['status']=='not_issued','wrong provenance')
        for f,h in doc['files'].items():src.pin(p/f,h)
    require(proof['assessed']==4 and proof['issued']==0 and proof['old_task']==parent['receipt']['task'] and
            proof['readback']==AFTER and not any(proof[x] for x in ('signal','rank','current')),'misinterpreted scope')
    require(proof['program']=='aadb0f9be4220ea1eee4e27f16cab7141f4307c5d80a00405e042bad5e34ca51' and
        proof['units']=='8b27d1eba86608004b0a2ee5f8670a2fb67fe843051d6b05e31111c2adce5cff','independent code')
    cfg,sessions,dm,dp,files,times,_=get_sources(src)
    db=duckdb.connect(':memory:',config={'threads':1,'memory_limit':'400MB','max_temp_directory_size':'0B','temp_directory':str(DATA/'tmp')})
    checked={}
    try:
        for lane in DATES:
            stage=json.loads((ARCHIVE/(lane+'-keys.json')).read_bytes())
            checked[lane]=convert_check(db,lane,proof['summary'][lane],data['lines'][lane],files[-2:] if lane=='long' else files[-1:],stage)
    finally:db.close()
    verify_sources(src.pins)
    value=dict(schema='02-01-quantity-reconciliation/1',inputs=src.pins,independent=PROOF,source=WIRE,assessment=proof['manifests'],
       receiver_program=proof['program'],receiver_units=proof['units'],checked=checked,proven='same historical volume cells, exception owners and scientific strings; four unissued dispositions',
       not_proven='receiver did not review a signal snapshot, qualification, equity entitlement, risk availability, or economic utility',
       candidate_count=None,positions=False,current=False,signal=False,automatic=False)
    path=DATA/'readback-B04-01.json'
    with locked(MVP,True):
        if not path.exists():put(path,encode(value))
        require(path.read_bytes()==encode(value),'readback drift')
        print(digest(path),[(k,q['decimal_cells'],q['exponent_cells']) for k,q in checked.items()])
if __name__=='__main__':main()
