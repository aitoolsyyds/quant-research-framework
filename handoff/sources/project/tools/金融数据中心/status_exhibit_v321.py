from status_filings_v321 import *
from trial_v32 import bind
EX=OUT/'NXAT附件.json'
def check_exhibit(online=False):
    pins,targets=seats()
    bind(PROOF,'89f5377ee3d34ee38b31736c67d574bac756ba15cc8e4a5b191b991809e1ffde',pins)
    bind(PLAN,read(PROOF)['plan'],pins)
    x,=[f for f in read(PLAN)['filings'] if f['symbol']=='NXAT' and f['filed']=='2026-11-17']
    p=x['path']
    check(verify_doc(p)==read(PROOF)['files'][p],'form')
    doc='nexusadvanced_ex99-1.htm'
    check('href="'+doc+'"' in (RAW/p).read_text().lower(),'exhibit')
    r=str(Path(p).with_name(doc))
    if online and not (RAW/r).exists():
        guard(RAW/r,4<<30)
        check(not (RAW/r).with_suffix('.part').exists() and not (RAW/r).with_suffix('.htm.json').exists(),'partial')
        fetch(r)
    return save_new(EX,dict(program=sha(Path(__file__)),pins=pins,formal=False,returns_read=False,
            docs={'ex99-1':dict(x,form='6-K EX-99.1',path=r,file=verify_doc(r))}))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'SEC新增历史包.lock'):
        print(check_exhibit(ap.parse_args().fetch))
