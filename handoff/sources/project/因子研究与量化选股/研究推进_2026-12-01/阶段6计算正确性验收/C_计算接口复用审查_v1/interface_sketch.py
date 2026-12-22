"""DESIGN SIGNATURES ONLY. No reader, kernel, score, label or writer implementation."""
from dataclasses import dataclass
from typing import Iterator, Literal
from decimal import Decimal

@dataclass(frozen=True)
class Window:
    length: int
    unit: Literal['sessions','input_bars','calendar_months','fiscal_quarters','fiscal_years','recursive_history']
    lag: int
    minimum_history: int
    missing_reset_policy: str

@dataclass(frozen=True)
class RoleBinding:
    role: str
    fields: tuple[str,...]
    source_snapshot: str
    unit_contract_hash: str
    availability_basis: Literal['actual_verified','approved_assumed_clock','named_retrospective_mode']
    availability_model_id: str | None

@dataclass(frozen=True)
class CalculationRequest:
    source_id: str
    original_definition_version: str
    project_definition_version: str
    kernel_id: str
    kernel_version: str
    parameter_json: str                 # canonical JSON exact params, no inferred defaults
    input_manifest_hash: str            # role/field/unit/availability positive whitelist
    registry_sha256: str
    registry_version: str
    stage5_approval_path: str
    stage5_approval_sha256: str
    role_bindings: tuple[RoleBinding,...]
    input_frequency: str
    score_frequency: str
    period_convention: str
    period_id: str
    signal_available_at: str            # timezone-aware ISO UTC, independent of period label
    window: Window
    security_ids: tuple[str,...]        # source native security class; issuer-scope facts remain tagged
    output_components: tuple[str,...]
    cohort_manifest_hash: str | None    # mandatory for cross-section/peer operations
    expected_member_count: int | None   # roster count incl missing values;not only finite featurecount
    resource_budget: tuple[int,int]     # finite input/output bytes;sample scope controller supplied

@dataclass(frozen=True)
class FeatureRow:
    source_id: str
    project_definition_version: str
    original_definition_version: str
    kernel_version: str
    equivalence_claim: Literal['NATIVE_PROJECT_VARIANT','SOURCE_RECIPE_TARGET_NOT_YET_PROVED','SOURCE_EQUIVALENCE_ACCEPTED']
    parameter_hash: str
    input_manifest_hash: str
    component_id: str
    security_id: str
    period_id: str
    period_convention: str
    signal_available_at: str
    latest_input_available_at: str | None
    availability_basis: str
    availability_model_id: str | None
    raw_value: Decimal | float | int | str | None
    value_kind: Literal['decimal','float','integer','categorical']
    unit_basis: str
    value_status: str
    reason_codes: tuple[str,...]
    evidence_ref: str                   # sidecar ref,not unbounded row provenance duplication
    direction: int | None              # metadata only, no auto-orientation or percentile


def calculate(request: CalculationRequest, *, reader: object) -> Iterator[FeatureRow]:
    """Future minimal dispatcher; reader is existing Stage5Reader, not a new data loader.

    1 Pin trusted stage5 approval/registry;guard every source-role via reader.read_for_use.
    2 Resolve exact implementation binding;no symbol-only fallback or held-source upgrades.
    3 Read only registered role/field projection through existing data purpose adapters.
    4 Check actual batch keys/units/grid/availability/cohort against returned contract.
    5 Invoke existing pure kernel,retain all request keys/component rows+missing statuses.
    6 Validate output availability/rawrepresentation;no futurelabels/scoring/weights/orders.
    """
    raise NotImplementedError('design only;controller chooses implementation batch')
