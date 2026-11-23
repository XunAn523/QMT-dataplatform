"""Boundary search handles exact start/end and empty index archive nodes."""
import unittest

from audit_index_archive_inventory import node_coverage


class Node:
    class DType:
        names = ('datetime', 'openPrice')

    dtype = DType()

    def __init__(self, dates):
        self.dates = dates

    def __len__(self):
        return len(self.dates)

    def __getitem__(self, index):
        return {'datetime': self.dates[index]}


class ArchiveInventoryTests(unittest.TestCase):
    def test_range_is_start_inclusive_end_exclusive(self):
        result = node_coverage(Node([202403060000, 202403070000,
                                     202610090000, 202610100000]))
        self.assertEqual(result['requested_rows'], 2)
        self.assertEqual(result['requested_first'], 202403070000)
        self.assertEqual(result['requested_last'], 202610090000)

    def test_empty_node(self):
        self.assertEqual(node_coverage(Node([]))['status'], 'EMPTY')


if __name__ == '__main__':
    unittest.main()
