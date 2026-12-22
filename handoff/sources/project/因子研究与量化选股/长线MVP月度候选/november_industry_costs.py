"""Check issuer-reported industry-specific cost rows against the frozen gross-profit input."""

from fsds_coverage import OUT
from november_consolidated_costs import run_batch

COMPONENTS = {
    "AAL": ("total operating revenues", "aircraft fuel and related taxes", "regional expenses",
            "maintenance materials and repairs", "other rent and landing fees", "aircraft rent"),
    "CEG": ("operating revenues", "purchased power and fuel", "operating and maintenance",
            "taxes other than income taxes"),
    "CHDN": ("total net revenue", "live and historical racing", "wagering services and solutions", "gaming", "all other"),
    "COIN": ("total revenue", "transaction expense"),
    "CSX": ("revenue", "labor and fringe", "purchased services and other", "fuel", "equipment and other rents"),
    "EVRG": ("operating revenues", "fuel and purchased power", "spp network transmission costs", "operating and maintenance"),
    "EXC": ("total operating revenues", "purchased power", "purchased fuel", "operating and maintenance", "taxes other than income taxes"),
    "EXE": ("total revenues and other", "production", "gathering processing and transportation", "marketing"),
    "FANG": ("total revenues", "lease operating expenses", "production and ad valorem taxes",
             "gathering processing and transportation", "purchased oil expense"),
    "FOXA": ("revenues", "operating expenses"),
    "HLT": ("total revenues", "ownership", "reimbursed expenses"),
    "JBHT": ("total operating revenues", "rents and purchased transportation", "fuel and fuel taxes",
             "operating supplies and expenses", "operating taxes and licenses"),
    "JBLU": ("total operating revenues", "aircraft fuel", "landing fees and other rents",
             "aircraft rent", "maintenance materials and repairs"),
    "MAR": ("", "owned leased and other expense", "reimbursed expenses"),
    "NWSA": ("total revenues", "operating expenses"),
    "ODFL": ("revenue from operations", "operating supplies and expenses", "operating taxes and licenses",
             "purchased transportation"),
    "RUN": ("total revenue", "cost of customer agreements and incentives", "cost of energy systems and product sales"),
    "SAIA": ("operating revenue", "purchased transportation", "fuel operating expenses and supplies",
             "operating taxes and licenses"),
    "TLN": ("operating revenues", "energy expenses", "operation maintenance and development"),
    "UAL": ("total operating revenue", "aircraft fuel", "landing fees and other rent",
            "aircraft maintenance materials and outside repairs", "regional capacity purchase", "aircraft rent"),
    "VNOM": ("total operating income", "production and ad valorem taxes"),
    "XEL": ("total operating revenues", "electric fuel and purchased power", "cost of natural gas sold and transported",
            "cost of sales other", "operating and maintenance expenses"),
}
AIRLINE = ("fuelcosts", "airlinecapacitypurchasearrangements", "aircraftmaintenancematerialsandrepairs",
           "landingfeesandotherrentals", "aircraftrental")
UTILITY_O_AND_M = "utilitiesoperatingexpensemaintenanceoperationsandothercostsandexpenses"
COMMON_UTILITY = ("costdirectmaterial", UTILITY_O_AND_M, "taxesexcludingincomeandexcisetaxes")
US_GAAP_COSTS = {
    "AAL": AIRLINE, "JBLU": AIRLINE, "UAL": AIRLINE,
    "CEG": COMMON_UTILITY, "EXC": COMMON_UTILITY,
    "COIN": ("informationtechnologyanddataprocessing",),
    "CSX": ("laborandrelatedexpense", "othercostandexpenseoperating", "fuelcosts"),
    "EVRG": ("utilitiesoperatingexpensemaintenanceandoperations",),
    "EXE": ("resultsofoperationsproductionorliftingcosts", "resultsofoperationstransportationcosts"),
    "FANG": ("resultsofoperationsproductionorliftingcosts", "productiontaxexpense", "operatingleaseexpense"),
    "FOXA": ("operatingcostsandexpenses",),
    "JBHT": ("fuelcosts", "directtaxesandlicensescosts"),
    "NWSA": ("operatingcostsandexpenses",),
    "ODFL": ("operatingcostsandexpenses", "directtaxesandlicensescosts"),
    "SAIA": ("directtaxesandlicensescosts",),
    "VNOM": ("productiontaxexpense",),
    "XEL": ("othercostofoperatingrevenue", UTILITY_O_AND_M),
}
CUSTOM_COSTS = {
    "CSX": ("equipmentandotherrents",),
    "EVRG": ("fuelandpurchasedpower", "sppnetworktransmissioncosts"),
    "FANG": ("gatheringprocessingandtransportation", "purchasedoilexpense"),
    "HLT": ("ownershipexpenses", "reimbursedexpenses"),
    "JBHT": ("rentsandpurchasedtransportation", "operatingsuppliesandexpenses"),
    "ODFL": ("purchasedtransportation",),
    "SAIA": ("purchasedtransportation", "purchasedtransportations", "fueloperatingexpensesandsupplies",
             "fueloperatingexpensesandsuppliesss"),
    "TLN": ("energyexpenses", "operationmaintenanceanddevelopmentexpense"),
    "XEL": ("electricfuelandpurchasedpower", "costofnaturalgassoldandtransported"),
}
TAG_EXTENSIONS = {
    t: {"additional_cost_tags": tuple(f"us-gaap:{tag}" for tag in US_GAAP_COSTS.get(t, ()))
         + tuple(f"{t.lower()}:{tag}" for tag in CUSTOM_COSTS.get(t, ()))}
    for t in COMPONENTS
}
TAG_EXTENSIONS["XEL"]["additional_revenue_tags"] = ("us-gaap:regulatedandunregulatedoperatingrevenue",)
TAG_EXTENSIONS["MAR"]["label_aliases"] = {"owned leased and other direct": "owned leased and other expense"}
TAG_EXTENSIONS["RUN"]["label_aliases"] = {
    "cost of solar energy systems and product sales": "cost of energy systems and product sales",
}


if __name__ == "__main__":
    run_batch(
        OUT / "2026-11-年度与合计成本出榜输入.csv", OUT / "2026-11行业成本原报", COMPONENTS,
        OUT / "2026-11-行业成本出榜输入.csv", OUT / "2026-11行业成本逐股核对.csv", "industry_costs",
        tag_extensions=TAG_EXTENSIONS,
    )
