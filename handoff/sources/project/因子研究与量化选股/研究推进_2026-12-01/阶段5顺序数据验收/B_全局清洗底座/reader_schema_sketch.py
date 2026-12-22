"""PROPOSED API only.NOT an implemented/approved consumer.Do not use for research."""
from dataclasses import dataclass
from typing import Literal,Sequence,Mapping,Iterator,Any

@dataclass(frozen=True)
class PhysicalSourceRef:
    source_snapshot_id:str
    source_table:str
    source_file_id:str
    source_path:str
    parquet_physical_ordinal:int
    source_row_group:int
    source_row_offset:int
    csv_logical_ordinal:int|None=None

@dataclass(frozen=True)
class AvailabilityPolicy:
    mode:Literal['verified_only','explicit_approved_assumption']
    model_id:str|None=None
    # Unknown actual published_at/available_at stayNULL evenwhenassumption isrequested.

@dataclass(frozen=True)
class TableVersion:
    table:str
    source_version:str
    schema_version:str
    cleaning_version:str
    storage_complete:bool
    approved_purposes:tuple[str,...]

class GlobalFactReader:
    def __init__(self,catalog_path:str):
        """Bindcompletecatalog/schema/adapters/sourceversions;rejectunbound or incomplete."""
        raise NotImplementedError('design only;controller has not dispatched implementation')
    def table_version(self,table:str)->TableVersion:
        raise NotImplementedError
    def read_facts(self,table:str,*,fields:Sequence[str],filters:Mapping[str,Any]|None=None,
                   native_security_ids:Sequence[int]|None=None,include_isolated:bool=True)->Iterator[Any]:
        """Typed source facts+QC/rowrefs.Allversions retained.No factor/window/rank operation."""
        raise NotImplementedError
    def resolve_raw(self,refs:Sequence[PhysicalSourceRef],*,fields:Sequence[str])->Any:
        """Locatefrozeninputrowgroup+offset,return exactsource strings withoutre-cleaning."""
        raise NotImplementedError
    def asof_facts(self,table:str,*,request_keys:Any,fields:Sequence[str],decision_at:str,
                   purpose:str,availability:AvailabilityPolicy)->Any:
        """Backwardavailabilityselection BEFOREquality;keeprequestkeys+nullreasons.
        Exactnative/period/dimensionrules fromapproveddomainadapter.
        verified_only neverfallsbacktoassumedtime;no latest-goodfallback.
        """
        raise NotImplementedError
