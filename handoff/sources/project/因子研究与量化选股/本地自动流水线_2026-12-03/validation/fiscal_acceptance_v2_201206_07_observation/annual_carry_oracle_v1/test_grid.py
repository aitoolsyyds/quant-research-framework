import unittest
from repair_expected import month_grid


class Grid(unittest.TestCase):
    def test_january_december_2011_overlap_only_in_june_2012(self):
        jan=2011*12
        dec=jan+11
        june=2012*12+5
        old={"r":"2011-01-01"}
        new={"r":"2011-12-31"}
        g=month_grid({dec:new,jan:old},june+11)
        self.assertIs(g[june-1],old)
        self.assertIs(g[june],new)
        self.assertIs(g[june+11],new)
        self.assertNotIn(june+12,g)
        self.assertIs(month_grid({dec:new,jan:old},june-1)[june-1],old)

    def test_no_overlap_and_quality_cell_not_replaced_by_older_known(self):
        known={"value":"previous"}
        missing={"state":"HELD"}
        g=month_grid({0:known,11:missing},20)
        self.assertIs(g[17],missing)
        g=month_grid({0:known,12:missing},20)
        self.assertIs(g[17],known)
        self.assertIs(g[18],missing)


if __name__=="__main__":
    unittest.main(verbosity=2)
