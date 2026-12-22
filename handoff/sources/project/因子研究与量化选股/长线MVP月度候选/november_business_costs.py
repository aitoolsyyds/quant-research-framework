"""Reconcile directly identified business costs, including reviewed non-financial amendments."""

from fsds_coverage import OUT
from november_consolidated_costs import run_batch

COMPONENTS = {
    "BKR": ("total revenue", "cost of goods sold", "cost of services sold"),
    "CGON": ("total revenues", "cost of sales"),
    "CHRW": ("total revenues", "purchased transportation and related services", "purchased products sourced for resale"),
    "MARA": ("revenues", "purchased energy costs", "operating and maintenance costs",
             "third party hosting and other energy costs"),
    "PAYX": ("total revenue", "cost of service revenue"),
    "TECH": ("net sales", "cost of sales"),
    "VSAT": ("total revenues", "cost of service revenues", "cost of product revenues"),
}
COST_EXTENSIONS = {
    "CGON": ("ck0001991792:costofsales",),
    "MARA": ("mara:purchasedenergycosts", "mara:costoperatingandmaintenance",
             "mara:thirdpartyhostingandotherenergycosts"),
}
AMENDMENTS = {
    "TECH": {
        "0001140361-26-041062": ("solely for the purpose of including the information required by part iii",
                                "does not change any previously reported financial results"),
        "0001104659-26-126284": ("solely to correct the signature page",
                                "no other changes have been made to the original report"),
    },
}


if __name__ == "__main__":
    run_batch(
        OUT / "2026-11-合并项目分列出榜输入.csv", OUT / "2026-11业务线成本原报", COMPONENTS,
        OUT / "2026-11-业务线成本出榜输入.csv", OUT / "2026-11业务线成本逐股核对.csv", "business_costs",
        tag_extensions={ticker: {"additional_cost_tags": tags} for ticker, tags in COST_EXTENSIONS.items()},
        amendment_scopes=AMENDMENTS,
    )
