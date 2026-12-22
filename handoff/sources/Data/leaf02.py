"""Additive data-purpose records. Shared lock and immutable history, no impact on Data/current.json."""
from handoff import *
import re
SCOPES={'sec':('edgar_original_fields','cover_context','unit_reconciliation'),
        'diagnostics':('historical_clock','coverage_diagnostics'),
        'current_check':('freshness_diagnostics',)}
OFF=dict(rank=False,current=False,orders=False,historical_picks=False,automated_schedule=False,positions=False)
def area(name):
    require(name in SCOPES,'unknown purpose')
    return check_path(DATA/name,DATA)
def checked(name,pin,deep=True):
    base=area(name)
    p=check_path(base/'current.json',base)
    raw=p.read_bytes()
    entry=json.loads(raw)
    require(raw==encode(entry) and set(entry)=={'batch_id','manifest','status','sha256'} and entry['sha256']==pin,'pointer')
    bid=entry['batch_id']
    require(re.fullmatch('data02-'+name+'-[0-9a-f]{24}',bid) and entry['status']=='diagnostic_only','disabled')
    require(entry['manifest']=='releases/'+bid+'/manifest.json','manifest path')
    mp=check_path(base/entry['manifest'],base)
    b=mp.read_bytes()
    require(sha(b)==pin,'pinned manifest')
    m=json.loads(b)
    require(b==encode(m) and m['batch_id']==bid and m['withdrawn_at'] is None and m['status']==entry['status'],'manifest')
    require(m['schema']=='02-purpose/1' and m['purpose']==name and m['permissions']==OFF and m['allowed_uses']==list(SCOPES[name]),'permission change')
    actual={k:v for k,v in m.items() if k not in ('batch_id','published_at','supersedes','fingerprint')}
    ident=sha(encode(actual))
    require(ident==m['fingerprint'] and bid=='data02-'+name+'-'+sha(encode([ident,m['supersedes']]))[:24],'content identity')
    require(set(x.name for x in mp.parent.iterdir())==set(m['files'])|{'manifest.json'},'file list')
    for k,h in m['files'].items():
        require(k==Path(k).name and digest(check_path(mp.parent/k,mp.parent))==h,'file drift')
    if deep:verify_sources(m['sources'])
    require(p.read_bytes()==raw,'entry moved')
    return m
def release(name,src,files,summary,previous=None):
    storage()
    require(files and all(re.fullmatch('[a-z0-9_-]+[.](json|html|md)',k) and k!='manifest.json' for k in files),'filename')
    src.code('leaf02.py')
    src.code('handoff.py')
    core=dict(schema='02-purpose/1',purpose=name,files={k:sha(v) for k,v in files.items()},sources=src.pins,
              status='diagnostic_only',real_data=True,quality='field_verification_only' if name=='sec' else 'C',
              allowed_uses=list(SCOPES[name]),permissions=OFF,signal_available_at=None,
              summary=summary,withdrawn_at=None)
    fingerprint=sha(encode(core))
    base=area(name)
    # Re-hash large inputs outside the shared write lock and bind their device/inode, size and timestamp at commit.
    def signature():
        entries={}
        for key in src.pins:
            part,suffix=key.split('/',1)
            r=PROJECT if part=='project' else ROOT
            st=check_path(r/suffix,r).stat()
            entries[key]=(st.st_dev,st.st_ino,st.st_ctime_ns,st.st_mtime_ns,st.st_size)
        return entries
    initial=signature()
    verify_sources(src.pins)
    with locked(MVP,True):
        require(initial==signature(),'source drift in review')
        base.mkdir(exist_ok=True)
        releases=check_path(base/'releases',base)
        releases.mkdir(exist_ok=True)
        ptr=check_path(base/'current.json',base)
        old=None
        if ptr.exists():
            old=json.loads(ptr.read_bytes())
            before=checked(name,old['sha256'],False)
            if before['fingerprint']==fingerprint:
                require(all(before[k]==v for k,v in core.items()),'changed reuse')
                return old,'reused'
            require(previous==old['sha256'],'unreviewed replacement')
        else:require(previous is None,'missing predecessor')
        bid='data02-'+name+'-'+sha(encode([fingerprint,old]))[:24]
        dest=check_path(releases/bid,releases)
        if not dest.exists():
            with tempfile.TemporaryDirectory(dir=base,prefix='.02-stage-') as tmp:
                stage=Path(tmp)/bid
                stage.mkdir()
                for k,v in files.items():put(stage/k,v)
                put(stage/'manifest.json',encode(dict(core,fingerprint=fingerprint,published_at=utc(),batch_id=bid,supersedes=old)))
                sync(stage)
                stage.rename(dest)
                sync(releases)
        mp=check_path(dest/'manifest.json',dest)
        manifest=json.loads(mp.read_bytes())
        require(manifest==dict(core,fingerprint=fingerprint,published_at=manifest['published_at'],batch_id=bid,supersedes=old),'uncommitted version mismatch')
        require(encode(manifest)==mp.read_bytes() and set(x.name for x in dest.iterdir())==set(files)|{'manifest.json'},'incomplete stage')
        require(all(check_path(dest/k,dest).read_bytes()==v for k,v in files.items()),'payload drift')
        require(initial==signature(),'source changed')
        entry=dict(status='diagnostic_only',batch_id=bid,manifest=str(mp.relative_to(base)),sha256=digest(mp))
        put(ptr,encode(entry),True)
        checked(name,entry['sha256'],False)
        return entry,'published'
