"""Synthetic scope, receipt and restart checks, plus a metadata-only full build."""
from dataclasses import replace
from datetime import datetime, timedelta
import json
from pathlib import Path
import tempfile
import unittest

from batch import NodeReceipt, Readiness, ReuseWindow, bind_to_queue, freeze_month_inputs, needed, persist_month
from first_wave import command_plan, new_materialization
from plan import HERE, SOURCE_IDS, build, key, selected_ids, sha, shift, wire

PIN='ab'*32
EPOCH='cd'*32


def fixture(p='201002'):
    clock='2010-03-01T21:00:01+00:00'
    m=dict(period=p,clock=clock,target_node=key(p),target_count=80,planned_keys=160,
           ranks=[dict(rank=key(shift(p,-12*i)),lag=key(shift(p,-12*(i+1)))) for i in range(1,6)],
           candidate_rd_cohorts=[key(shift(p,-i)) for i in range(12)])
    ids=list(range(100,180))
    nd={}
    receipts={}
    out=dict(task=m,delayed_output=dict(asof_at=clock))
    for n,roles in needed(m).items():
        output=n.startswith('DELAYED:')
        own=clock if output else datetime(int(n[8:12]),int(n[12:14]),28,21,tzinfo=datetime.fromisoformat(clock).tzinfo).isoformat()
        if not output:
            nd[n]={'request':{'asof_at':own}}
        cohort='DELAYED_OUTPUT_MASK_ONLY' if output else 'FIXED_SNAPSHOT_OWN_ASOF_WINDOW'
        coords=selected_ids(m,ids)
        receipts[n]=NodeReceipt(EPOCH,n,own,PIN,PIN,roles,cohort,100,
                                delayed_output_population_sha=sha(wire(coords['output_ids'])) if output else None)
    return out,dict(months={p:out},history_nodes=nd),ids,receipts


class TestBatch(unittest.TestCase):
    PROOF_KIND='ARTIFICIAL'
    def test_full_calendar_exact_without_payload(self):
        plan,detail=build()
        self.assertEqual(plan['totals']['reference_nodes'],264)
        self.assertEqual(plan['totals']['pending_keys'],974164)
        self.assertEqual((plan['first_wave']['keys'],plan['first_wave']['samples'],plan['first_wave']['reference_union']),
                         (10328,96,24))
        self.assertEqual(len(plan['first_wave']['reference_d65_needed']),12)
        self.assertEqual(len(detail['months']),192)
        self.assertFalse(plan['first_wave']['production_enabled'])

    def test_first_new_d65_plan_does_not_admit_reused_dates_again(self):
        plan,details=build()
        prior=command_plan()
        self.assertEqual(len(prior['requested_qualification']),14)
        self.assertEqual(len(prior['old_rd_coverage_candidates']),11)
        selected={p:list(range(1,details['months'][p]['task']['target_count']+1))
                  for p in plan['first_wave']['months']}
        q=new_materialization(details,plan['first_wave'],selected)
        self.assertEqual(q['unique_XNAS_state_dates'],14)
        self.assertEqual({x['key'] for x in q['nodes']}, {x['node'] for x in prior['requested_qualification']})
        self.assertEqual({a['delayed_date'] for a in q['anchors'].values()},{'2010-03-01','2010-04-01'})
        selected['201003']=selected['201003'][:-1]
        with self.assertRaisesRegex(ValueError,'FULL_A66_OUTPUT_AXIS'):
            new_materialization(details,plan['first_wave'],selected)

    def test_future_samples_deterministic_on_ordering(self):
        unit,_,ids,_=fixture()
        one=selected_ids(unit['task'],ids)
        two=selected_ids(unit['task'],reversed(ids))
        self.assertEqual(one,two)
        self.assertEqual(len(one['sample_keys']),48)
        self.assertEqual({x[1] for x in one['sample_keys']},set(SOURCE_IDS))
        with self.assertRaisesRegex(ValueError,'EXACT_ELIGIBLE_OUTPUT_AXIS'):
            selected_ids(unit['task'],ids[:-1]+[ids[0]])

    def test_frozen_201001_sample_selection_unchanged(self):
        before=__import__('plan').PIPE/'cross26_qualification_shortcircuit_candidate/HISTORY2_FIRST_READSET.json'
        expected=__import__('plan').PIPE/'validation/history2_reference_v1/PRESPECIFIED_READY.json'
        m=json.loads(before.read_bytes())
        pred=json.loads(expected.read_bytes())
        got=selected_ids(m,[int(n.split(':')[1]) for n in m['output_ids']])
        self.assertEqual(got['full_key_sha256'],pred['full_key_sha256'])
        self.assertEqual(got['sample_keys'],pred['sample_keys'])

    def test_unproved_current_never_becomes_empty_roster(self):
        unit,details,ids,recs=fixture()
        cache=Readiness(EPOCH,PIN,recs,self.PROOF_KIND)
        good=freeze_month_inputs(unit,details,cache,ids)
        self.assertEqual(len(good['own_evidence']),19)
        miss=dict(recs)
        del miss['HISTORY:200402']
        with self.assertRaisesRegex(ValueError,'MISSING_OWN_NODE_COMMIT'):
            freeze_month_inputs(unit,details,Readiness(EPOCH,PIN,miss,self.PROOF_KIND),ids)
        wrong=dict(recs)
        wrong['HISTORY:200402']=replace(wrong['HISTORY:200402'],own_asof='2004-03-01T21:00:00+00:00')
        with self.assertRaisesRegex(ValueError,'INVALID_OR_NONREUSABLE_NODE_RECEIPT'):
            freeze_month_inputs(unit,details,Readiness(EPOCH,PIN,wrong,self.PROOF_KIND),ids)
        with self.assertRaisesRegex(ValueError,'DELAYED_OUTPUT_MEMBERSHIP_SHA'):
            freeze_month_inputs(unit,details,cache,ids[:-1]+[999])

    def test_stage_handoff_no_override_or_duplicate(self):
        unit,details,ids,recs=fixture()
        good=freeze_month_inputs(unit,details,Readiness(EPOCH,PIN,recs,self.PROOF_KIND),ids)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve()
            p=persist_month(root)
            graph=bind_to_queue([good],p)
            self.assertEqual(graph,bind_to_queue([good],p))
            self.assertFalse(graph['real_command_registered'])
            self.assertEqual([r['receipt_stage'] for r in graph['jobs']],
                             ['EXPECTED_READY','COMPUTE_COMMIT','COMPARISON_READY'])
            changed=dict(good,max_output_bytes=42)
            with self.assertRaisesRegex(ValueError,'EXISTING_MONTH_BINDING_DRIFT'):
                bind_to_queue([changed],p)
            with self.assertRaisesRegex(ValueError,'DUPLICATE_MONTH'):
                bind_to_queue([good,good],p)

    def test_same_rank_pair_one_memo_call_and_wrong_role_refused(self):
        _,_,_,recs=fixture()
        cache=ReuseWindow(Readiness(EPOCH,PIN,recs,self.PROOF_KIND),limit=2)
        got=[]
        for _ in range(2):
            self.assertEqual(cache.get('RANK_PAIR','HISTORY:200902',lambda:got.append(1) or 7,lag='HISTORY:200802'),7)
        self.assertEqual(got,[1])
        with self.assertRaisesRegex(ValueError,'EXACT_OWN_ROLE_LAG_PAIR'):
            cache.get('RANK_PAIR','HISTORY:200802',lambda:0,lag='HISTORY:200902')


if __name__=='__main__':
    unittest.main(verbosity=2)
