"""Revalidate local gap review inputs before displaying aggregate checks."""
import receipt as r,coverage02
PIN='6230bee1d52232dc5b573ea0ad294873af3f065b318fcb721d311512a3fbcb04'
def checked(path,key):
    raw=r.raw_file(r.ROOT,path,64<<20)
    if r.sha(raw)!=key:raise ValueError('changed')
    return raw
def read(personal,cache):
    if personal.get('state')!='reconciled':return dict(state='not_applicable')
    try:
        path='Framework/01-b04-'+PIN[:16]+'.json'
        proof=r.parse(checked(path,PIN))
        checked('Framework/share_units.py',proof['units'])
        checked('Framework/audit_b04.py',proof['program'])
        sources={}
        for slug,pin in proof['manifests'].items():
            base='Data/assessment/'+slug+'/'
            doc=r.parse(checked(base+'manifest.json',pin))
            for name,key in doc['files'].items():checked(base+name,key)
            sources.update(doc['inputs'])
        for name,key,field in [('readback-risk-v2-01','readback','source_inputs'),('volume-check','volume','inputs')]:
            sources.update(r.parse(checked('Data/'+name+'.json',proof[key]))[field])
        if len(sources)!=proof['dependencies']:raise ValueError('missing dependency')
        for name,key in sources.items():coverage02.source(name,key,cache)
        checked(path,PIN)
        return dict(state='not_issued',proof=PIN,issued=0,assessed=4,
                    lines={k:{a:v[a] for a in ('cells','fractional','scientific','zero')} for k,v in proof['summary'].items()})
    except (OSError,KeyError,ValueError,TypeError,AttributeError):
        return dict(state='unavailable')
