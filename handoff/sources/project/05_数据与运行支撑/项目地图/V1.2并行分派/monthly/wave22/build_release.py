"""Transplant the already exercised Wave20 coordinator with exact new bound scopes."""
import ast
import json

from preflight import CONTROL,HERE,MONTHLY,checked,need,pin,read,seal

BASE = MONTHLY/'wave20'
OLD = '548c5cee151ae4c84edd2e13ff7c6d61a75b9e227e04f98641271f36266a7805'
SCHEMA = 'MONTH43_2014_DAILY54_2023_PAIR_V1'


def edit(text, replacements):
    for old,new in replacements:
        need(text.count(old)==1,'ORIGINAL_SOURCE_RELOCATION_DRIFT '+old)
        text = text.replace(old,new,1)
    return text


def generate(name, content):
    path = HERE/name
    compile(content,str(path),'exec')
    if path.exists():
        need(path.read_text()==content,'CANDIDATE_FILE_DRIFT '+name)
    else:
        with path.open('x') as output:
            output.write(content)
    return pin(path)


def main():
    prior = pin(BASE/'RELEASE.json')
    need(prior['sha256']==OLD,'WAVE20_RELEASE_DRIFT')
    refs = read(checked(prior))['files']
    contract = read(CONTROL)
    parent = checked(refs['coordinator.py']).read_text()
    start = '    daily.checked_predecessors(slot)'
    recheck = '        daily.checked_predecessors(read(checked(ref)))'
    parent = edit(parent,[('from bind_pair import','from pair_binding import'),
        ('from pair_parent import SIGNALS','from predecessor import validate_live\nfrom pair_parent import SIGNALS'),
        ('MONTH33_2014_DAILY53_2023_PAIR_V1',SCHEMA),
        ("c['lock']==str(REAL_LOCK)","c['real_shared_lock_path']==str(REAL_LOCK)"),
        ('RUN_MONTH33_2014_AND_DAILY53_2023','RUN_MONTH43_2014_AND_DAILY54_2023'),
        ("read(checked(read(checked(m['source']))['sources']['inventory']))","read(checked(m['inventory']))"),
        ("older = Path(read(m['source']['path'])['owner'])","older = MONTHLY/'wave21'/MONTH"),
        (start,start+'\n    signed_technical = validate_live(slot,identity)'),
        (recheck,recheck+"\n        need(validate_live(read(checked(ref)),identity)==signed_technical,'TECHNICAL_RELEASE_CHANGED')"),
        ('FISCAL_RELEASE_OR_STOP','TECHNICAL_RELEASE_OR_STOP'),
        ("caps = c['cumulative_caps']","caps = c['resource_group']"),
        ("caps['disk_reserve']+caps['outputs']","caps['disk_reserve']+caps['output_bytes']"),
        ("'fiscal_terminal_visible':FISCAL.is_file()","'technical_terminal_visible':FISCAL.is_file()"),
        ('One bounded lease owner for 33/2014 and the original Daily53 inherited entry.',
         'One bounded lease owner for 43/2014 and the original Daily54 inherited entry.')])
    worker = edit(checked(refs['month_worker.py']).read_text(),[('from bind_pair import','from pair_binding import'),
        ('released 33/2014 pair branch','released 43/2014 pair branch'),("'BUCKET':33","'BUCKET':43")])
    synthetic = edit(checked(refs['synthetic_worker.py']).read_text(),[('from bind_pair import','from pair_binding import'),
        ('WAVE20_TEST','WAVE22_TEST')])
    base_test = (BASE/'test_pair.py').read_text()
    (dry,) = (n for n in ast.parse(base_test).body if isinstance(n,ast.FunctionDef) and n.name=='dry_plans')
    body = '''def dry_plans(root,c):
    outputs = {}
    for role, key in (("month","native_plan"),("daily","installed_native_plan")):
        recorded = read(checked(c[role][key]))
        actual = run(recorded["argv"],0)
        expected = read(checked(recorded["stdout"]))
        need(json.loads(actual["stdout"])==expected and expected["dry_run"],"NEW_OWNER_PLAN_REPLAY_DRIFT "+role)
        need(not Path(c[role]["state"]).exists() and not Path(c[role]["output"]).exists(),"PLAN_CREATED_NATIVE_STATE "+role)
        outputs[role] = actual
    return outputs'''
    tests = edit(base_test,[('from bind_pair import','from pair_binding import'),('WAVE20_TEST','WAVE22_TEST'),
        (ast.get_source_segment(base_test,dry),body)])
    files = {'coordinator':generate('coordinator.py',parent),'month_worker':generate('month_worker.py',worker),
             'synthetic_worker':generate('synthetic_worker.py',synthetic),'tests':generate('test_pair.py',tests),
             'contract':pin(CONTROL),'binder':pin(HERE/'pair_binding.py'),'preflight':pin(HERE/'preflight.py'),
             'technical_predecessor':pin(HERE/'predecessor.py'),'original_wave20':prior,
             'month_node':contract['month']['node'],'month_year':contract['month']['year_readset'],
             'day_staging':contract['daily']['staging'],'day_launcher':contract['daily']['launcher'],
             'original_daily_binding':contract['daily']['formal_binding_source']}
    for ref in files.values():
        checked(ref)
    print(json.dumps(seal(HERE/'RELEASE.json',{'schema':SCHEMA,'owner':str(HERE),'files':files,
                                             'authority':'CURRENT_JOINT_ORDER_AND_POSITIVE_TECHNICAL_RELEASE_REQUIRED'}),ensure_ascii=False))


if __name__=='__main__':
    main()
