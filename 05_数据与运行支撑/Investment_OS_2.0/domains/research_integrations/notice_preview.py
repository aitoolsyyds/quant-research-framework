"""Prepare a preview from the same sealed 04 report rendered by the workbench."""

from ..historical_performance.workspace_snapshot import SOURCE_BINDING, select_historical_workspace


def from_report(cutoff):
    workspace = select_historical_workspace(cutoff).get("workspace")
    if workspace is None:
        raise ValueError("NATIVE_REPORT_NOT_YET_AVAILABLE")
    performance = workspace["performance"]
    currency = workspace["currency"]
    return {**{key: workspace[key] for key in SOURCE_BINDING}, "status": "preview_only",
            "external_delivery": "not_sent", "message": {
                "title": "MARA 历史回放 · 日终通知预览",
                "body": "\n".join((
                    f'估值时点（纽约） {workspace["valuation_at_new_york"]}',
                    f'期末净值 {performance["closing_nav"]} {currency}',
                    f'累计费用 {performance["fees"]} {currency}',
                    f'原报告 {workspace["report_id"]}',
                )),
            }}
