"""Compute an isolated proposal with PyPortfolioOpt, Riskfolio-Lib, and 03 checks."""

from shadow_cases import portfolio


def shadow(_root, _params):
    return portfolio()
