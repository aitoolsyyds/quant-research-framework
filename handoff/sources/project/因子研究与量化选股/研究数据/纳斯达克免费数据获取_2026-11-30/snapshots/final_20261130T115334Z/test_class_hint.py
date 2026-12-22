import unittest
from build_identity_tables import class_hint


class SecurityDescriptionTest(unittest.TestCase):
    def test_issuer_words_do_not_override_security_class(self):
        cases={
            'Brighthouse Financial, Inc. - Common Stock':'common_text_candidate',
            'Community Bancorp. - Common stock':'common_text_candidate',
            'Aldabra 4 Liquidity Opportunity Vehicle, Inc. - Class A Ordinary Shares':'ordinary_text_candidate',
            'Preferred Bank - Common Stock':'common_text_candidate',
            'Bond Technologies - Common Stock':'common_text_candidate',
        }
        for description,expected in cases.items():
            with self.subTest(description=description):
                self.assertEqual(class_hint(description),expected)

    def test_actual_noncommon_and_compound_classes_remain_distinct(self):
        cases={
            '6.125% Senior Notes due 2026':'debt',
            'Acme - Warrants to purchase Common Stock':'warrant',
            'Acme - Units, each consisting of Common Stock and one Warrant':'unit_or_package',
            'Acme - Rights':'right',
            'Acme - American Depositary Shares, representing ordinary shares':'depositary_security',
            'Common Stock and Warrants':'compound_security_description',
            'Unspecified beneficial interests':'unclassified',
        }
        for description,expected in cases.items():
            with self.subTest(description=description):
                self.assertEqual(class_hint(description),expected)


if __name__=='__main__':unittest.main()
