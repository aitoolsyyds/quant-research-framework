"""Read the sealed schedule used by the existing daily-close entry point."""

from domains.user_config import managed_close


def baseline():
    binding, registry = managed_close.registry_binding()
    origin = registry["calendar"]
    authority = managed_close.reference(origin["authority"])
    sessions = managed_close.sessions(origin)
    return {
        "registry_sha256": binding["sha256"],
        "schedule_sha256": origin["schedule"]["sha256"],
        "authority_sha256": origin["authority"]["sha256"],
        "market": authority["market"],
        "timezone": authority["timezone"],
        "start": authority["start"],
        "end": authority["end"],
        "approved_run_count": sum(run["source_scope"] == managed_close.CURRENT for run in registry["runs"].values()),
        "sessions": sessions,
    }
