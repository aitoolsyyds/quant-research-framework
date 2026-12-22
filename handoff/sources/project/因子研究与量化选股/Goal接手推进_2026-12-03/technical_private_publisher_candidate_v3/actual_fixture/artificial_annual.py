def run(req,out,*,appointments,targets,stop_after=None,reference=None):
    CALLS.append('ORIGINAL_ANNUAL_ENTERED')
    base=BASE
    batch,codec,rt,frame=base.runtime(req)
    rows=[]
    metadata={}
    commit=metadata|dict(keys=len(rows),canonical=hash_expected,states=dict(Counter(r['status'] for r in rows)))
    return commit
