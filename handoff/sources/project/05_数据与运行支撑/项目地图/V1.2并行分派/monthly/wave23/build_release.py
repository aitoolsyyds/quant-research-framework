"""Version the admission change against the immutable Wave22 computation and owner pins."""
import json
from dependency_audit import BASE,HERE,W22,checked,need,pin,read,seal

VERSION = 'MONTH43_2014_DAILY54_2023_PAIR_V2_SCHEDULING_ONLY'


def generate(name,body):
    p = HERE/name
    compile(body,str(p),'exec')
    if p.exists():
        need(p.read_text()==body,'EXISTING_VERSION_SOURCE_DIFFERS '+name)
    else:
        with p.open('x') as out:
            out.write(body)
    return pin(p)


def edit(source,changes):
    for old,new in changes:
        need(source.count(old)==1,'WAVE22_CANDIDATE_SOURCE_CHANGED '+old)
        source = source.replace(old,new)
    return source


def main():
    prior = pin(W22/'RELEASE.json')
    need(prior['sha256']==BASE,'EXACT_WAVE22_CANDIDATE_REQUIRED')
    files = read(checked(prior))['files']
    scope = read(checked(files['contract']))
    aud = pin(HERE/'DEPENDENCY_AUDIT.json')
    need(read(aud['path'])['bound_contract']==files['contract'],'FROZEN_INDEPENDENCE_AUDIT_NOT_BOUND')
    parent = checked(files['coordinator']).read_text()
    pre = '    daily.checked_predecessors(slot)\n    signed_technical = validate_live(slot,identity)'
    post = ("        daily.checked_predecessors(read(checked(ref)))\n"
            "        need(validate_live(read(checked(ref)),identity)==signed_technical,'TECHNICAL_RELEASE_CHANGED')")
    parent = edit(parent,[('from predecessor import validate_live','from admission import validate_live'),
        ("SCHEMA = 'MONTH43_2014_DAILY54_2023_PAIR_V1'",f"SCHEMA = '{VERSION}'"),
        ('RUN_MONTH43_2014_AND_DAILY54_2023','RUN_MONTH43_2014_AND_DAILY54_2023_AFTER_VERIFIED_RELEASE'),
        ('root==HERE/MONTH','root==CONTRACT.parent/MONTH'),
        (pre,'    signed_queue = validate_live(slot,identity)\n    daily.checked_predecessors(slot)'),
        (post,"        need(validate_live(read(checked(ref)),identity)==signed_queue,'PREDECESSOR_RELEASE_CHANGED')\n"
              "        daily.checked_predecessors(read(checked(ref)))"),
        ('TECHNICAL_RELEASE_OR_STOP','FISCAL_TERMINAL_OR_STOP'),
        ("'joint_control_source':ref}","'joint_control_source':ref,'queue_clearance':signed_queue}"),
        ("'daily_launch':day_launch,'daily_plan':plan}","'daily_launch':day_launch,'daily_plan':plan,'queue_clearance':signed_queue}"),
        ("'technical_terminal_visible':FISCAL.is_file()","'fiscal_native_terminal_visible':FISCAL.is_file()")])
    signed = {'coordinator':generate('coordinator.py',parent),'binder':pin(HERE/'pair_binding.py'),
              'admission':pin(HERE/'admission.py'),'dependency_audit':aud,'previous_release':prior}
    for role in ('month_worker','synthetic_worker','tests'):
        old = checked(files[role]); signed[role] = generate(old.name,old.read_text())
    signed |= {k:files[k] for k in ('contract','month_node','month_year','day_launcher','day_staging','original_daily_binding')}
    for name in ('node','year_readset'):
        checked(scope['month'][name])
    for ref in signed.values():
        checked(ref)
    print(json.dumps(seal(HERE/'RELEASE.json',{'schema':VERSION,'owner':str(HERE),'files':signed,
                      'authority':'CURRENT_SLOT_AND_BOTH_OWN_NATIVE_WAITS_AND_POSITIVE_RELEASES',
                      'technical_numeric_acceptance_granted':False,'new_data_scopes_granted':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
