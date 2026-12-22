"""Verify and reference the successful v1 phases without reopening source files."""
from pathlib import Path

from runtime import HERE, metadata, pin, require, setup, verify_commit, write

V1=HERE.parent/'history2_checkpoint_runtime_v1'
REAL=V1/'real_201001_v1'
REAL_PINS={
    'BINDING.json':'34329d204dedb6acd63595ee4fe2a85309d56b4a095af81fcb92d53eeedaaadc',
    'input/COMMIT.json':'b35ae32375145ab5fe294f0d2edb5bd50e36684ac03791f5d18c6cda164334d6',
    'expected/COMMIT.json':'0df438f923127205656cc726b08fa8d3d6341417175c4d818282f9e062e3bd94',
    'compute/attempts/1.json':'d2dceb4c6ff5ecc6b9d1c9fd3fdf5bfa38afb2739700a35c14ff72313fbd3abf',
}


def stat_sig(path):
    s=path.stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def adopt(root,prior,mode,timeouts):
    prior=Path(prior)
    require(prior.resolve()==prior and root!=prior,'ADOPTION_REQUIRES_DIFFERENT_OWNED_ROOT')
    if mode=='real':
        require(prior==REAL,'EXACT_ACCEPTED_V1_RUN')
        for name,sha in REAL_PINS.items():
            require(pin(prior/name)['sha256']==sha,'V1_ADOPTION_BASE_DRIFT')
    lock,binding=setup(root,mode,timeouts)
    with lock:
        old=metadata(prior/'BINDING.json')
        new=metadata(root/'BINDING.json')
        require(old['mode']==new['mode'] and old['config']==new['config'],'ADOPTION_SCOPE_OR_PROFILE_DRIFT')
        datum={'source':str(prior),'binding':binding,'source_binding':old['binding'],'phases':{},
               'original_source_reads':0,'data_objects_copied':0,
               'prior_retained_bytes':sum(f.stat().st_size for f in prior.rglob('*') if f.is_file())}
        for phase in ('input','expected'):
            origin=prior/phase
            p=metadata(origin/'COMMIT.json')
            require(p['phase']==phase and p['outcome']=='COMPLETE' and p['binding']==old['binding'],
                    'V1_PRIOR_PHASE_MUST_BE_COMMITTED')
            info={}
            for relative,ref in p['members'].items():
                path=origin/relative
                require(path.resolve()==path and not path.is_symlink() and path.stat().st_size==ref['bytes'],
                        'V1_PRIOR_MEMBER_SCOPE')
                info[relative]=stat_sig(path)
            if phase=='input' and mode=='real':
                index=metadata(origin/'INDEX.json')
                require(pin(origin/'INDEX.json')==p['members']['INDEX.json'],'V1_PRIOR_INPUT_INDEX_CHANGED')
                require(len(index['objects'])==717 and {r['pin']['path'] for r in index['objects'].values()}==
                        {r['path'] for r in new['config']['snapshots']},'V1_OWNED_SOURCE_SCOPE')
                for item in index['objects'].values():
                    require(stat_sig(origin/item['copy'])==item['copy_stat'],'V1_OWNED_OBJECT_DRIFT')
            datum['phases'][phase]=dict(source=str(origin),member_stats=info,source_commit=pin(origin/'COMMIT.json'))
        receipt=root/'ADOPTION.json'
        if receipt.exists():
            require(metadata(receipt)==datum,'ADOPTION_DRIFT')
        else:
            write(receipt,datum)
        for phase in ('input','expected'):
            origin=prior/phase
            old_commit=metadata(origin/'COMMIT.json')
            dest=root/phase
            dest.mkdir(exist_ok=True)
            if (dest/'COMMIT.json').exists():
                adopted=verify_commit(root,phase,binding)
                require(adopted.get('reused_from')==str(origin),'INCOMPATIBLE_EXISTING_PHASE')
            else:
                write(dest/'COMMIT.json',dict(old_commit,binding=binding,reused_from=str(origin)))
        return datum
