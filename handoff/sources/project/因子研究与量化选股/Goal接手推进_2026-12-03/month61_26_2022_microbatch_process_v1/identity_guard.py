"""Reject the exact old process; distinguish reused numeric PID/PGID."""
def gone(e,identity,groups):
 old_adapter=(e['supervisor_pgid'],e['adapter_start_identity']);old_supervisor=(e['supervisor_pgid'],e['supervisor_start_identity'])
 assert identity(e['pid'])!=old_adapter and identity(e['supervisor_pid'])!=old_supervisor,'EXACT_OLD_PROCESS_STILL_LIVE'
 if e['supervisor_pgid']in groups:
  current=identity(e['supervisor_pgid']);assert current is not None and current!=old_supervisor,'OLD_OR_UNIDENTIFIED_PROCESS_GROUP_STILL_LIVE'
 return True
