from fractions import Fraction
import unittest
from calculator import calculate

class SelectedAnnualContext:
    def __init__(self, **values):
        self.values = values
    def value(self, field):
        value = self.values[field]
        if value is None:
            raise ValueError('SOURCE_MISSING:' + field)
        return Fraction(value)

class CorrectionTests(unittest.TestCase):
    def test_apple_report_has_two_cash_components(self):
        c = SelectedAnnualContext(revenue=260174, cashneq=48844, investmentsc=51713)
        self.assertEqual(calculate(c), Fraction(260174, 100557))
        self.assertNotEqual(calculate(c), Fraction(260174, 48844))
    def test_missing_investments_does_not_fall_back_to_cash_only(self):
        with self.assertRaisesRegex(ValueError, 'SOURCE_MISSING:investmentsc'):
            calculate(SelectedAnnualContext(revenue=100, cashneq=20, investmentsc=None))
    def test_explicit_zero_investments_is_valid(self):
        self.assertEqual(calculate(SelectedAnnualContext(revenue=100, cashneq=20, investmentsc=0)), 5)
    def test_zero_broad_cash_is_held(self):
        with self.assertRaisesRegex(ValueError, 'ZERO_DIVISION'):
            calculate(SelectedAnnualContext(revenue=100, cashneq=0, investmentsc=0))
    def test_rejected_or_future_field_is_not_suppressed(self):
        class Context:
            def value(self, field):
                if field == 'investmentsc':
                    raise ValueError('REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL')
                return Fraction(20)
        with self.assertRaisesRegex(ValueError, 'AFTER_SIGNAL'):
            calculate(Context())

if __name__ == '__main__':
    unittest.main()
