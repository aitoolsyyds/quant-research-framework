"""Reconcile reported product and service revenue against the reviewed direct costs."""

from fsds_coverage import OUT
from november_consolidated_costs import run_batch

COMPONENTS = {
    "CDNA": ("total revenue", "cost of testing services", "cost of product", "cost of patient and digital solutions"),
    "DLTR": ("total revenue", "cost of sales"),
    "INTU": ("total net revenue", "cost of service revenue", "cost of product and other revenue"),
    "LQDA": ("total revenue", "cost of product sales", "cost of service revenue"),
    "MDGL": ("product revenue net", "cost of sales"),
    "MEDP": ("revenue net", "total direct costs"),
    "PTCT": ("total revenues", "cost of product collaboration and license sales excluding amortization of acquired intangible assets"),
    # The income statement's unlabeled total has the consolidated revenue context.
    "REGN": ("", "cost of goods sold", "cost of collaboration and contract manufacturing"),
    "RELY": ("revenue", "transaction expenses"),
    "RGEN": ("total revenue", "cost of goods sold"),
    "SOUN": ("revenues", "cost of revenues"),
}
COST_EXTENSIONS = {
    "MDGL": "us-gaap:operatingcostsandexpenses",
    "MEDP": "us-gaap:directoperatingcosts",
    "PTCT": "ptct:costofgoodsandserviceexcludingamortizationofintangibleassets",
    "RELY": "us-gaap:costofgoodsandserviceexcludingdepreciationdepletionandamortization",
}


if __name__ == "__main__":
    run_batch(OUT / "2026-11-月末申报时点出榜输入.csv", OUT / "2026-11主营收入成本后续原报", COMPONENTS,
              OUT / "2026-11-主营收入成本补证出榜输入.csv", OUT / "2026-11主营收入成本补证逐股.csv",
              "operating_costs",
              tag_extensions={ticker: {"additional_cost_tags": (tag,)} for ticker, tag in COST_EXTENSIONS.items()})
