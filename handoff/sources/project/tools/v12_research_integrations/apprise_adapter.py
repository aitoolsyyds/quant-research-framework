"""Run Apprise with exactly one in-process preview destination."""

from apprise import Apprise, AppriseAsset, NotifyType
from apprise.decorators import notify

from domains.research_integrations.notice_preview import from_report


def preview(_root, params):
    result = from_report(params.get("as_of"))
    captured = []

    @notify(on="investmentospreview", name="Investment OS Local Preview")
    def capture(body, title, notify_type, *args, **kwargs):
        captured.append({"body": body, "title": title})
        return True

    router = Apprise(asset=AppriseAsset(plugin_paths=[], storage_mode="memory", async_mode=False))
    if not router.add("investmentospreview://"):
        raise ValueError("APPRISE_LOCAL_DESTINATION_UNAVAILABLE")
    routed = router.notify(**result["message"], notify_type=NotifyType.INFO)
    if not routed or captured != [result["message"]]:
        raise ValueError("APPRISE_LOCAL_CAPTURE_MISMATCH")
    return {**result, "message": captured[0]}
