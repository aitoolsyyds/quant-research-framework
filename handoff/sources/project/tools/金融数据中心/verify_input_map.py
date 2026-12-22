"""Validate registration joins independently. Do not run or authorize factor code."""
from pathlib import Path
from center import ROOT,read,write,check,guard,now,sha
from governance import WORK,PLAN,RULE
from normalize import connect
import json

def verify():
    base=ROOT/'因子历史库/规划与交接/2015-2025'
    target=WORK/'因子输入'
    guard(target)
    ref=read(target/'待核索引.json')
    index=Path(ref['path'])
    check(index.resolve().is_relative_to(target.resolve()) and sha(index)==ref['sha256'],'manifest path')
    pin=read(index)
    check(pin['version']==RULE and pin['pins']['plan']==sha(PLAN) and pin['pins']['program']==sha(Path(__file__).with_name('input_map.py')),'map version')
    for group in ('definitions','calculators','inputs','outputs'):
        hashes=pin['outputs'] if group=='outputs' else pin['pins'][group]
        folder=base if group=='inputs' else index.parent if group=='outputs' else Path('.')
        for name,digest in hashes.items():check(sha(folder/name)==digest,'hash drift '+name)
    rows=read(index.parent/'组件需求.json')
    check(all(not r['eligible'] and 'R6' in r['gate'] for r in rows),'unearned clearance')
    for r in rows:
        if r['basis']=='frozen_definition_fields':
            entry=read(Path(r['definition']))['definitions'][r['source_id']]
            check(entry['field_roles']==r['candidate_fields'] and entry['start_bars']==r['auxiliary_requirements'][0]['start_bars'],'fallback evidence')
    with connect() as d:
        q=d.execute
        for view,path in [('registry',base/'指标与组件.csv'),('main_batches',base/'批次任务表.csv'),('mvp',base/'MVP首批任务表.csv'),('links',index.parent/'批次映射.csv'),('summary',index.parent/'因子需求.csv')]:
            d.read_csv(str(path),all_varchar=True,header=True).create_view(view)
        q('create temp table mapped(source_id varchar, component varchar, formula_version varchar, lane varchar, definition_sha256 varchar)')
        d.executemany('insert into mapped values (?,?,?,?,?)',[(r['source_id'],r['component'],r['formula_version'],r['lane'],r['definition_sha256']) for r in rows])
        pairs=[('select * from mapped','select source_id,component,formula_version,lane,definition_sha256 from registry'),
               ('select source_id from summary','select distinct source_id from registry'),
               ('select * from links','select COLUMNS(*) from (select * from main_batches union all by name select * from mvp)')]
        fields=','.join(x[0] for x in q('select * from links limit 0').description)
        for a,b in pairs:
            b=b.replace('COLUMNS(*)',fields)
            for x,y in [(a,b),(b,a)]:
                check(not q(f'({x}) except all ({y}) limit 1').fetchone(),'key mismatch')
        check(q('select count(*),count(distinct source_id),count(distinct lane),count(distinct definition_sha256) from mapped').fetchone()==(578,527,13,24),'scope')
        check(q('select count(distinct batch_id),count(distinct month) from links').fetchone()==(2244,132),'batches')
        count=q("""select count(*) from links b join mapped m using(lane)
            where b.component_lookup='指标与组件.csv where lane = '||b.lane
            or b.component_lookup='指标与组件.csv where source_id = '||m.source_id""").fetchone()[0]
        check(count==578*132+528,'join count')
        states=dict(q('select provisional,count(*) from summary group by 1').fetchall())
        check(not states.get('R1'),'release forbidden')
    result=dict(at=now(),map=ref,source_ids=527,components=len(rows),batches=2244,edges=count,provisional=states,
        status='REGISTRATION_ONLY',scope='Source links and versions only. Candidate fields, derivation, warmup, eligibility, units, historical clocks and license pending.')
    write(target/'映射回读.json',result)
    check(read(target/'映射回读.json')==result,'verification drift')
    print(count,states)
