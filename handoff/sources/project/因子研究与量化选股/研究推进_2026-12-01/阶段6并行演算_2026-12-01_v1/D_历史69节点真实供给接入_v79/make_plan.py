"""Materialize the D79 input whitelist from already frozen metadata, no payload reads."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

H=Path(__file__).resolve().parent
B=H.parent
D76=B/'D_余62桶批次与历史节点接入_v76'
D66=B/'D_四锚点109日资格名册恢复_v66'
D68=B/'D_历史收入研发ARY共享准备_v68'
D51=B/'D_财报非依赖通知解除修复_v51'
D49=B/'D_财报162跨日期人工输入适配_v49'
D31=B/'D_财报155上下文缺失与合并修复_v31'

CAPS=dict(prepared_bytes=39140529,control_bytes=16<<20,output_bytes=16<<20,rss_bytes=2<<30,threads=2,disk_reserve_bytes=8<<30)


def read(path,expected=None):
    raw=path.read_bytes()
    pin=dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())
    if expected:
        assert pin['sha256']==expected,path
    return json.loads(raw),pin


def match(pin):
    data=Path(pin['path']).read_bytes()
    assert len(data)==pin['bytes'] and sha256(data).hexdigest()==pin['sha256'],pin['path']
    return data


def parts(manifest,names):
    a=manifest.get('members',manifest.get('files'))
    if isinstance(a,list):
        a={Path(p['path']).name:p for p in a}
    return {n:a[n] for n in names}


def main():
    d76,primary=read(D76/'delivery_manifest.json','ef637d1968015a6d0533f487e92e4426ddb6d3ad26ce6e54e6356a550ab61372')
    c=d76['members']['history_69_static_read_scope.json']
    binding=json.loads(match(c))
    idx=json.loads(match(binding['ordinal_ordered_177_index']))
    d73=json.loads(match(binding['D73_acceptance']))
    assert d73['status']=='D73_ALL177_PREPARED_ARY_TAPES_INDEPENDENT_STRUCTURE_ALIGNMENT_QUALITY_ACCEPTED'
    assert idx['retained_tape_rows']==d73['retained_unique_ordinals']==180986
    assert len(idx['ordered_part_ids'])==177 and len(set(idx['ordered_part_ids']))==177
    roster_m,roster_mp=read(D66/'delivery_manifest.json','6935a668b88c90ce0305384f4613582ead886bc33e3547ad3e9477895c31b489')
    ri=roster_m['linked_producer_outputs']['index.json']
    roster_index=json.loads(match(ri))
    nodes=json.loads(match(binding['D68_node_contract']))['nodes']
    nt={n['node']['key']:n for n in nodes}
    assert len(nt)==69
    frames={row['date']:row for row in roster_index['dates']}
    for item in nodes:
        q=item['node']; f=frames[q['date_key']]
        n=next(n for n in f['nodes'] if n['key']==q['key'])
        assert n['known_at']==q['known_at_model'] and n['policy']==q['policy']
        assert sum(f['counts'].values())==21052 and q['actual_published_at'] is q['actual_available_at'] is None
    ship={}
    for pid in idx['ordered_part_ids']:
        p=idx['parts'][pid]
        ship[pid]=dict(rows=p['retained_rows'],ordinal_range=p['ordinal_range'],tapes=p['tapes'])
    prepared=[p for s in ship.values() for p in s['tapes'].values()]
    assert len(prepared)==531 and sum(x['bytes'] for x in prepared)==14543851
    prepared+=[*binding['exact_reference_objects_once'],binding['D66_roster']]
    assert len({p['path'] for p in prepared})==535 and sum(p['bytes'] for p in prepared)==CAPS['prepared_bytes']
    for p in prepared:
        s=Path(p['path']).stat(); assert s.st_size==p['bytes']
        if 'mtime_ns' in p: assert p['mtime_ns']==s.st_mtime_ns
        if 'stat' in p: assert p['stat']==[s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]
    for pin in binding['existing_code_pins'].values(): match(pin)
    extra={}
    for folder,want,files in ((D68,'e47677581c445e04ab3d7815026478a7058dc86524bb75e2ed40ce0d843ca65c',('prepare_history.py',)),
       (D49,'355de1f9b00d575198498d73c26651c7249cbf89c2dd0649aaa83f24bdc872bd',('adapter.py',))):
        m,mp=read(folder/'delivery_manifest.json',want)
        for pin in parts(m,files).values():
            match(pin)
            extra[folder.name+'/'+Path(pin['path']).name]=pin
    p=D31/'fiscal_context.py'
    # D51 calls precisely this helper; verify the copy from D31's own source manifest.
    m,m31=read(D31/'delivery_manifest.json')
    pin=parts(m,('fiscal_context.py',))['fiscal_context.py']
    assert pin['path']==str(p)
    match(pin)
    extra['D31/aware']=pin
    result=dict(status='D79_CODE_PREPARATION_ONLY_NO_REAL_RELEASE',parent_plan=c,parent_manifest=primary,
        tape_index=binding['ordinal_ordered_177_index'],D73_acceptance=binding['D73_acceptance'],
        D66_manifest=roster_mp,D66_index=ri,D66_acceptance=binding['D66_independent_acceptance'],
        roster=binding['D66_roster'],references=binding['exact_reference_objects_once'],
        node_contract=binding['D68_node_contract'],nodes=nodes,ordered_tape_parts=ship,
        public_code={**binding['existing_code_pins'],**extra},caps=CAPS,
        requirement_counts=Counter(u['use'] for item in nodes for u in item['uses']),
        physical_original_reads=0,old_D22_reads=0,observed_prepared_body_reads=0,effects_authorized=False)
    with (H/'provider_plan.json').open('x') as f:
        json.dump(result,f,ensure_ascii=False,separators=(',',':'))
        f.write('\n')
    print('D79_PROVIDER_PLAN_ONLY',len(nodes),len(ship),len(prepared),CAPS['prepared_bytes'],flush=True)


if __name__=='__main__':
    main()
