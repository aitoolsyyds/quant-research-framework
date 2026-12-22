"""Compile the exact first follow-up qualification workset, metadata only."""
import json
from pathlib import Path

from plan import HERE, PIPE, WAVE, build, load, publish, require, sha, wire

FIRST=PIPE/'cross26_qualification_shortcircuit_candidate/HISTORY2_FIRST_READSET.json'
FIRST_SHA='d9dbe9e6f9a32f9a7319d4f3eba1a227558b959cf8249c8d7e1f35eddc383d11'


def new_materialization(details,first_wave,output_populations):
    """Return the D65 input-only plan after caller gives the verified A66 output IDs."""
    keys=first_wave['reference_d65_needed']
    nodes=[details['history_nodes'][k]['request'] for k in keys]
    months=first_wave['months']
    nodes.extend(details['months'][p]['delayed_output'] for p in months)
    days={r['date_key'] for r in nodes}
    require(len(days)==len(nodes)==14,'EXACT_14_NEW_QUALIFICATION_DATES')
    anchors={}
    for p in months:
        t=details['months'][p]['task']
        ids=list(output_populations[p])
        require(all(type(n) is int and n>0 for n in ids) and len(set(ids))==len(ids)==t['target_count'],
                'FULL_A66_OUTPUT_AXIS_BEFORE_D65_COMPARISON')
        anchors[p]=dict(endpoint=t['observation'],delayed_date=t['delayed'],
                        selected_native_ids=sorted(ids),delayed_eligible_count=t['target_count'])
    # New materialization emits 14 date rows. Links to reused D66 rows
    # are checked against the full handoff graph, never dereferenced from this subset.
    edges=[]
    for p in months:
        for hop in details['months'][p]['task']['ranks']:
            if {hop['rank'],hop['lag']}<=set(keys):
                item=dict(use='HISTORICAL_RANK',node=hop['rank'],lag_node=hop['lag'])
                if item not in edges:
                    edges.append(item)
    return dict(nodes=nodes,unique_XNAS_state_dates=len(days),anchors=anchors,edges=edges)


def command_plan():
    plan,details=build()
    controls=[]
    first=load(FIRST,FIRST_SHA,controls)
    pp=first['provider_pilot']
    pilot=load(Path(pp['path']),pp['sha256'],controls)
    new_dates=[dict(node=n,request=details['history_nodes'][n]['request'])
               for n in plan['first_wave']['reference_d65_needed']]
    new_dates+=[dict(node='DELAYED:'+m,request=details['months'][m]['delayed_output']) for m in WAVE]
    peers=set(plan['first_wave']['reference_d66_reuse'])
    rd_union={n for m in WAVE for n in details['months'][m]['task']['candidate_rd_cohorts']}
    first_rd=set(details['months']['201001']['task']['candidate_rd_cohorts'])
    ready=dict(status='CANDIDATE_FIRST_WAVE_EXACT_NO_REAL_EXECUTION',months=WAVE,requested_qualification=new_dates,
        reuse_d66_roster=pilot['roster'],reuse_d66_index=pilot['D66_index'],reuse_d66_reference_nodes=sorted(peers),
        d65_future_prepared_inputs=plan['pins']['qualification_inputs'],delta_new_native_positions=14*21052,
        old_rd_coverage_candidates=sorted(rd_union&first_rd),new_rd_coverage_nodes=sorted(rd_union-first_rd),
        carrier_witness_rule='For ranks/lag check all required peer keys. First-month witness is reusable only if exact same native, role, own cutoff, and scope.',
        real_commands_enabled=False,source_bodies_read=0,effects=False,controls=controls)
    require(len(new_dates)==14 and len(peers)==12 and len(rd_union)==13 and len(rd_union&first_rd)==11,
            'FIRST_FOLLOWUP_REFERENCE_WAVE')
    return ready


if __name__=='__main__':
    result=command_plan()
    publish(HERE/'FIRST_WAVE_HANDOFF.json',result)
    print(wire({k:v for k,v in result.items() if k in ('status','months','delta_new_native_positions','reuse_d66_roster',
                                                        'reuse_d66_index','new_rd_coverage_nodes')}).decode().strip())
