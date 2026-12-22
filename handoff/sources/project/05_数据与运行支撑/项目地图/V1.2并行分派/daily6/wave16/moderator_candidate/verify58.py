"""Use the proven Daily57 readback and three-file posting for the real Daily58 artifacts."""
from hashlib import sha256
import inspect
from pathlib import Path

UPSTREAM = Path(__file__).resolve().parents[2]/"wave15/moderator_candidate/verify57.py"
previous = UPSTREAM.read_bytes()
assert sha256(previous).hexdigest()=="e334343f336dac7df39db136032e3ba39b33f45eb0540f4fe862df9431101390"
program = previous.decode()
edits = (
    ("import launch57 as native","import launch58 as native"),
    ('monthly/wave26/controller_runs/moderator_after_fiscal201808_09',
     'monthly/wave27/controller_runs/moderator_after_fiscal201810_11'),
    ('CANDIDATE_57_2023.json','CANDIDATE_58_2023.json'),
    ('FORMAL56 = SOURCE56.with_name("MODERATOR_FORMAL_ACCEPTANCE.json")',
     'FORMAL56 = UPSTREAM.with_name("MODERATOR_FORMAL_ACCEPTANCE.json")'),
    ('    assert len(axis["accepted_periods"])==106 and {"201808","201809"}<=set(axis["accepted_periods"])',
     '    assert len(axis["accepted_periods"])>=108 and {"201810","201811"}<=set(axis["accepted_periods"])'),
    ('assert axis["accepted_keys"]==40761630','assert axis["accepted_keys"]>=41535018'),
    ('{native.PRIOR,"fiscal162.201808.201809"}',
     '{native.PRIOR,"cross26.00.2016.segment.064_072","fiscal162.201810.201811"}'),
    ('fields["frame_count"]==1288','fields["frame_count"]==1349'),
    ('len(field["input_refs"])==30','len(field["input_refs"])==31'),
    ('"ids % 64 == 57"','"ids % 64 == 58"'),
    ('"== 12640"','"== 12789"'),
    ('"337 * 250"','"316 * 250"'),
    ('(57, "2023")','(58, "2023")'),
    ("'== 57 and'","'== 54 and'"),
    ('fiscal_baseline=dict(periods=106,keys=40761630)','fiscal_at_collection=ledger_observation(H.raw_formal())["fiscal"]'),
    ('PASS_DAILY57_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY','PASS_DAILY58_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY'),
    ('PASS_DAILY_57_2023_FORMAL','PASS_DAILY_58_2023_FORMAL'),
)
for before,after in edits:
    expected = 2 if before=="PASS_DAILY57_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY" else 1
    assert program.count(before)==expected,before
    program=program.replace(before,after)
prefix,main = program.rsplit('if __name__=="__main__":',1)
assert main.strip()=="main()"
exec(compile(prefix,__file__+":pinned_daily57_successor","exec"))


def ledger_observation(snapshot):
    raw = snapshot["raw"]
    progress = json.loads(raw[L.PROGRESS])
    fiscal = progress["FISCAL162_formal_axis_current"]
    return dict(files={name:L.sha(data) for name,data in raw.items()},events_bytes=len(raw[L.EVENTS]),
                axes={name:L.sha(L.wire(value)) for name,value in progress.items()},
                daily=progress[S.AXIS],fiscal=dict(periods=len(fiscal["accepted_periods"]),keys=fiscal["accepted_keys"]))


def movement_from(before,current):
    """Report shared additions and prove the old event prefix is still intact."""
    now = ledger_observation(current)
    full = current["raw"][L.EVENTS]
    prefix = full[:before["events_bytes"]]
    assert L.sha(prefix)==before["files"][L.EVENTS],"SHARED_EVENT_PREFIX_CHANGED"
    extras = [dict(event=e.get("event"),task_id=e.get("task_id"),slots=e.get("slots"),keys=e.get("keys"))
              for e in map(json.loads,full[before["events_bytes"]:].splitlines())]
    return dict(changed_files=[name for name in now["files"] if now["files"][name]!=before["files"][name]],
                changed_progress_axes=sorted(name for name in now["axes"].keys()|before["axes"].keys()
                                             if now["axes"].get(name)!=before["axes"].get(name)),
                appended_events=extras, fiscal_before=before["fiscal"],fiscal_at_readback=now["fiscal"],
                exact_prior_event_prefix_preserved=True, uses_current_shared_documents_at_publication=True)


def same_scope_baseline(before,current):
    prior = ledger_observation(before)
    drift = movement_from(prior,current)
    assert S.AXIS not in drift["changed_progress_axes"]
    assert all(e["event"]!=S.EVENT for e in drift["appended_events"])
    return drift


BASELINE_RECORD = HERE/"BASELINE_OBSERVATION.json"
replay_runtime |= dict(ledger_observation=ledger_observation,same_scope_baseline=same_scope_baseline,BASELINE_RECORD=BASELINE_RECORD)
copy_source = inspect.getsource(old.rehearse)
copy_edits = (
    ('    assert H.raw_formal() == before','    same_scope_baseline(before,H.raw_formal())\n'
     '    baseline_record = publish(BASELINE_RECORD,ledger_observation(before))'),
    ('    assert before == current, "Formal ledger moved during copy rehearsal"',
     '    parallel = same_scope_baseline(before,current)'),
    ('PASS_DAILY56_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY','PASS_DAILY58_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY'),
    ('official_unchanged=True, formal_writes=0','official_unchanged=before==current, parallel_shared_changes=parallel, '
     'baseline_observation=baseline_record, formal_writes=0'),
)
for before,after in copy_edits:
    assert copy_source.count(before)==1,before
    copy_source=copy_source.replace(before,after)
mod = old.rehearse.__globals__ | replay_runtime
exec(compile(copy_source,__file__+":preserve_other_family_progress","exec"),mod)
rehearse=mod["rehearse"]

raw_formal_gate = adapt(old.formal_gate,replay_runtime,(
    ('PASS_DAILY56_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY','PASS_DAILY58_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY'),
    ('review["official_unchanged"]','review["parallel_shared_changes"]["exact_prior_event_prefix_preserved"]'),
))
def publication_context(snapshot):
    review = W.checked(S.pin(REVIEW))
    baseline = W.checked(review["baseline_observation"])
    return movement_from(baseline,snapshot)


command_source=inspect.getsource(old.check_or_post)
command_edits=(
    ('P.official_position()["formal_55"]','formal_position()["previous_event"]'),
    ('PASS_DAILY_56_2023_FORMAL','PASS_DAILY_58_2023_FORMAL'),
    ('preview_add=check_snapshot(current))','preview_add=check_snapshot(current),shared_since_copy=publication_context(current))'),
    ('        expected = check_snapshot(before)','        current_shared = publication_context(before)\n'
     '        expected = check_snapshot(before)'),
    ('other_axes_and_fiscal_index_unchanged=True, at=R.now())',
     'other_axes_and_fiscal_index_unchanged=True, shared_since_copy=current_shared, at=R.now())'),
)
for before,after in command_edits:
    assert command_source.count(before)==1,before
    command_source=command_source.replace(before,after)
controller = old.check_or_post.__globals__ | replay_runtime | dict(formal_gate=formal_gate,publication_context=publication_context)
exec(compile(command_source,__file__+":fresh_shared_baseline","exec"),controller)
formal_command=controller["check_or_post"]


if __name__=="__main__":
    main()
