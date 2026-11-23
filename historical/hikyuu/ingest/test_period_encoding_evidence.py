import unittest
from historical.hikyuu.ingest.period_encoding_evidence import classify_losses


class EncodingEvidenceTests(unittest.TestCase):
    def test_tiny_source_difference_is_classified_not_declared_exact(self):
        result = classify_losses({'open':'1691.0000000000002'}, {'open':'-2E-13'})
        self.assertEqual(result['open']['classification'], 'FLOAT64_ULP_COMPATIBLE_RESIDUE')
        self.assertEqual(result['open']['loss'], '-2E-13')

    def test_material_price_and_amount_differences_are_never_hidden(self):
        result = classify_losses({'open':'12.3454', 'amount':'100.5'},
                                 {'open':'-0.0004', 'amount':'0.5'})
        self.assertEqual(result['open']['classification'], 'OTHER_PRECISION_LOSS')
        self.assertEqual(result['amount']['classification'], 'OTHER_PRECISION_LOSS')

    def test_zero_and_invalid_are_explicit(self):
        self.assertEqual(classify_losses({'open':'12'}, {'open':'0.0'}), {})
        with self.assertRaises(ValueError):
            classify_losses({'open':'NaN'}, {'open':'0.1'})


if __name__ == '__main__':
    unittest.main()
