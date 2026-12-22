"""History2 batch handoff: prepare single shared archive, bind node evidence, seal month coordinates.

No scheduler, real payload reader or formula is invoked by this module.
"""
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from plan import graph, publish, require, selected_ids, sha, stamp, wire


@dataclass(frozen=True)
class NodeReceipt:
    epoch: str
    key: str
    own_asof: str
    qualification_sha: str
    field_evidence_sha: str
    roles: tuple
    proof_scope: str
    full_native_axis: int
    unknown_policy: str = 'PRESERVE_UNKNOWN'
    delayed_output_population_sha: str | None = None

    def evidence_id(self):
        return sha(wire(vars(self)))


@dataclass(frozen=True)
class Readiness:
    epoch: str
    archive_pin: str
    node_receipts: object
    artifact_kind: str

    def __post_init__(self):
        require(self.artifact_kind in ('ARTIFICIAL','REAL_PREPARED'), 'EXPLICIT_READINESS_KIND')
        require(_sha(self.epoch) and _sha(self.archive_pin),'PINNED_SHARED_ARC_EPOCH')
        d=dict(self.node_receipts)
        require(all(key==r.key and r.epoch==self.epoch for key,r in d.items()),
                'NODE_RECEIPTS_SNAPSHOT_EPOCH_MISMATCH')
        object.__setattr__(self,'node_receipts',MappingProxyType(d))


def _sha(s):
    return isinstance(s,str) and len(s)==64 and all(c in '0123456789abcdef' for c in s)


def needed(month):
    target,edges,rd=graph(month)
    out={}
    def put(k,role):
        out.setdefault(k,set()).add(role)
    put(target,'TARGET_CARRIER')
    for rank in edges:
        put(rank['rank'],'RANK_CURRENT')
        put(rank['lag'],'RANK_LAG')
    for n in rd:
        put(n,'RD_CURRENT_COHORT')
    put('DELAYED:'+month['period'],'DELAYED_OUTPUT')
    return {k:tuple(sorted(v)) for k,v in sorted(out.items())}


def freeze_month_inputs(month_detail, complete_details, shards, eligible_ids, *, max_disk_bytes=128<<20):
    """Build an immutable handoff only when exact own-date evidence has been committed.

    The caller supplies the verified receipt set, accepted output-mask IDs, and
    staged archive identity. Never infers qualifications or existence from a
    row missing in the cache.
    """
    m=month_detail['task']
    p=m['period']
    require(p!='201001','FIRST_MONTH_ALREADY_CHECKED_NO_NEW_TASK')
    require(max_disk_bytes>0,'POSITIVE_BOUNDED_OUTPUT')
    coordinates=selected_ids(m,eligible_ids)
    assert_plan=complete_details['months'][p]
    require(month_detail==assert_plan,'EXACT_FROZEN_MONTH')
    nodes=needed(m)
    available=shards.node_receipts
    require(set(nodes)<=set(available),'MISSING_OWN_NODE_COMMIT')
    selected=[]
    for key,roles in nodes.items():
        row=available[key]
        delayed=key.startswith('DELAYED:')
        target=assert_plan['delayed_output'] if delayed else complete_details['history_nodes'][key]['request']
        total=21052 if shards.artifact_kind=='REAL_PREPARED' else row.full_native_axis
        require(stamp(row.own_asof)==stamp(target['asof_at']) and set(roles)<=set(row.roles)
                and row.epoch==shards.epoch and row.full_native_axis==total and total>=m['target_count']
                and row.unknown_policy=='PRESERVE_UNKNOWN'
                and _sha(row.qualification_sha) and _sha(row.field_evidence_sha)
                and row.proof_scope==('DELAYED_OUTPUT_MASK_ONLY' if delayed else 'FIXED_SNAPSHOT_OWN_ASOF_WINDOW'),
                'INVALID_OR_NONREUSABLE_NODE_RECEIPT:'+key)
        if delayed:
            require(row.delayed_output_population_sha==sha(wire(coordinates['output_ids'])),
                    'DELAYED_OUTPUT_MEMBERSHIP_SHA')
        selected.append(dict(node=key,roles=roles,evidence=row.evidence_id()))
    return dict(
        status='BOUND_CANDIDATE_HANDOFF_NO_COMPUTE',period=p,origin=shards.artifact_kind,
        epoch=shards.epoch,archive_pin=shards.archive_pin,own_evidence=selected,
        coordinates=coordinates,profiles=dict(ranks='D83_D87_C68_STRICT',rd='D83_D87_D24_C24_STRICT',
                                             output='HISTORY2_STRICT_FIXED_SNAPSHOT_WITNESS_CANDIDATE_V1'),
        max_output_bytes=max_disk_bytes,financial_body_reads=0,effects=False,
    )


def bind_to_queue(handoffs, persist):
    """Seal a fixed sequenced graph. Existing scheduler owns admission/retries."""
    require(handoffs and len({h['epoch'] for h in handoffs})==1
            and len({h['archive_pin'] for h in handoffs})==1,
            'ONE_PREPARED_SNAPSHOT_PER_BATCH')
    ordered=sorted(handoffs,key=lambda h:h['period'])
    require(len({h['period'] for h in ordered})==len(ordered),'DUPLICATE_MONTH')
    fingerprints=[]
    previous=None
    jobs=[]
    for h in ordered:
        p=h['period']
        ident=sha(wire(h))
        persist(p,h)
        expected=f'history2.{p}.expected'
        compute=f'history2.{p}.compute'
        check=f'history2.{p}.check'
        # Month ordering bounds parallel memory. A completed month is never
        # rerun merely to reuse its qualifications/rank input data.
        deps=[] if previous is None else [previous]
        jobs.extend([
            dict(id=expected,depends=deps,receipt_stage='EXPECTED_READY',handoff_sha=ident),
            dict(id=compute,depends=[expected],receipt_stage='COMPUTE_COMMIT',handoff_sha=ident),
            dict(id=check,depends=[compute],receipt_stage='COMPARISON_READY',handoff_sha=ident),
        ])
        previous=check
        fingerprints.append(ident)
    return dict(jobs=jobs,handoffs=fingerprints,max_parallel_history2_workers=1,real_command_registered=False)


class ReuseWindow:
    """Size-independent control bound on resident tagged node results within one owner process.

    Durable evidence and owned archive stay separate. The caller may reconstruct
    an evicted rank/rd intermediate from the owned cache, not the original files.
    Final output, future notices on carry, and output qualification are outside
    this cache.
    """
    def __init__(self, ready, limit=20):
        require(0<limit<=20,'BOUNDED_NODE_MEMO')
        self.ready=ready
        self.limit=limit
        self.entries=OrderedDict()

    def get(self,kind,node,compute,*,lag=None):
        require(kind in ('RANK_PAIR','RD_COHORT'),'ONLY_NODE_INTERMEDIATES')
        base=self.ready.node_receipts[node]
        if kind=='RANK_PAIR':
            old=self.ready.node_receipts[lag]
            require(stamp(old.own_asof)<stamp(base.own_asof) and 'RANK_CURRENT' in base.roles
                    and 'RANK_LAG' in old.roles,'EXACT_OWN_ROLE_LAG_PAIR')
            branch=(base.evidence_id(),old.evidence_id())
        else:
            require(lag is None and 'RD_CURRENT_COHORT' in base.roles,'OWN_RD_REPORT_COHORT_ROLE')
            branch=(base.evidence_id(),)
        k=(self.ready.epoch,self.ready.archive_pin,kind,*branch)
        if k in self.entries:
            self.entries.move_to_end(k)
            return self.entries[k]
        value=compute()
        if len(self.entries)==self.limit:
            self.entries.popitem(last=False)
        self.entries[k]=value
        return value


def persist_month(root):
    """Return a no-overwrite checker/publisher for candidate handoff metadata."""
    root=Path(root)
    require(root.resolve()==root and root.is_dir(),'OWN_HANDOFF_ROOT')
    def put(p,h):
        require(len(p)==6 and p.isdecimal(),'CANONICAL_MONTH_KEY')
        target=root/f'{p}.handoff.json'
        if target.exists():
            require(target.read_bytes()==wire(h),'EXISTING_MONTH_BINDING_DRIFT')
        else:
            publish(target,h)
    return put
