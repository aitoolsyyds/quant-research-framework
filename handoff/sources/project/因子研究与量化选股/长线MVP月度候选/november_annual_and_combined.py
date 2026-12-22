"""Reconcile the Arrowhead annual and Intuitive Machines quarterly disclosures."""

from fsds_coverage import OUT
from november_consolidated_costs import run_batch

LUNR_COST_TAGS = (
    "us-gaap:costofgoodsandserviceexcludingdepreciationdepletionandamortization",
    "lunr:costofrevenuenotfromcustomerexcludingdepreciationdepletionandamortization",
    "lunr:costofgoodsandserviceincludingnotfromcustomerexcludingdepreciationdepletionandamortization",
)


if __name__ == "__main__":
    run_batch(
        OUT / "2026-11-业务线成本出榜输入.csv", OUT / "2026-11业务线成本原报",
        {"ARWR": ("total revenue", "cost of product revenue"), "LUNR": ("total revenues", "total cost of revenues")},
        OUT / "2026-11-年度与合计成本出榜输入.csv", OUT / "2026-11年度与合计成本核对.csv", "annual_combined",
        tag_extensions={
            "ARWR": {"additional_cost_tags": ("us-gaap:productionanddistributioncosts",)},
            "LUNR": {"additional_cost_tags": LUNR_COST_TAGS},
        },
        comparative_layouts={
            ("LUNR", "2025-09-30"): ("total revenues", "cost of revenue excluding depreciation",
                                     "cost of revenue excluding depreciation affiliated companies"),
        },
        combined_cost_layouts={
            ("LUNR", "2025-12-31"): ("total revenues", "cost of revenue excluding depreciation and amortization",
                                     "cost of revenue excluding depreciation and amortization affiliated companies"),
            ("LUNR", "2026-03-31"): ("total revenues", "cost of product revenue excluding depreciation and amortization",
                                     "cost of service revenue excluding depreciation and amortization",
                                     "cost of grant revenue excluding depreciation and amortization",
                                     "cost of service revenue excluding depreciation and amortization affiliated companies"),
        },
        annual_issuers={"ARWR"},
    )
