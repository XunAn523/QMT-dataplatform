import random
import pytest
from heapq import nlargest, nsmallest
from operator import itemgetter

from realtime.streaming.l2_fit import _PriceBook, L2Fitter
from realtime.streaming import PriceLevel, RealtimeContractError


def test_price_index_matches_full_scan_for_random_mutations():
    randomizer = random.Random(19)
    book = _PriceBook()
    reference = {}
    for _ in range(3000):
        price = randomizer.randrange(1, 300)
        if randomizer.randrange(3):
            quantity = randomizer.randrange(100)
            book[price] = reference[price] = quantity
        else:
            assert book.pop(price, None) == reference.pop(price, None)
        assert book.top(10, reverse=True) == nlargest(10, reference.items(), key=itemgetter(0))
        assert book.top(10, reverse=False) == nsmallest(10, reference.items(), key=itemgetter(0))
        assert dict(book) == reference
    book.clear()
    assert book.top(10, reverse=True) == []


def test_top_depth_does_not_scan_all_retained_levels():
    class NoItemsScan(_PriceBook):
        def items(self):
            raise AssertionError("full-book scan in snapshot")
    book = NoItemsScan({float(i): float(i + 1) for i in range(4096)})
    assert book.top(2, reverse=True) == [(4095., 4096.), (4094., 4095.)]
    del book[4095.]
    assert book.top(1, reverse=True) == [(4094., 4095.)]


def test_bulk_snapshot_keeps_zero_and_duplicate_validation_contract():
    fitter = L2Fitter(max_depth=10)
    a, zero = PriceLevel(10, 20), PriceLevel(10, 0)
    assert dict(fitter._levels_to_book((zero, a, zero))) == {10: 20}
    assert dict(fitter._levels_to_book((zero,))) == {}
    with pytest.raises(RealtimeContractError, match="duplicate price"):
        fitter._levels_to_book((a, zero, a))


def test_mixed_zero_snapshot_visits_input_only_once():
    class Once(tuple):
        visits = 0

        def __iter__(self):
            self.visits += 1
            assert self.visits == 1, "mixed-zero snapshot traversed twice"
            return super().__iter__()

    levels = Once(PriceLevel(i+1, 0 if i % 5 == 0 else i+2) for i in range(4096))
    book = L2Fitter(max_depth=10)._levels_to_book(levels)
    assert len(book) == 3276
    assert book.top(1, reverse=True) == [(4095, 4096)]


def test_bulk_snapshot_matches_legacy_validation_with_zero_duplicates():
    rng = random.Random(2103)
    fitter = L2Fitter(max_depth=10)
    for _ in range(500):
        levels = tuple(PriceLevel(rng.randrange(1, 30), rng.randrange(3)) for _ in range(40))
        reference = {}
        duplicate = False
        for level in levels:
            if level.quantity:
                if level.price in reference:
                    duplicate = True
                    break
                reference[level.price] = level.quantity
        if duplicate:
            with pytest.raises(RealtimeContractError, match="duplicate price"):
                fitter._levels_to_book(levels)
        else:
            assert dict(fitter._levels_to_book(levels)) == reference


def test_bulk_snapshot_hashes_each_nonzero_price_only_once():
    class CountedPrice(float):
        hashes = 0

        def __hash__(self):
            type(self).hashes += 1
            return super().__hash__()

    levels = tuple(PriceLevel(CountedPrice(i + 1), 0 if i % 5 == 0 else 10)
                   for i in range(4096))
    book = L2Fitter(max_depth=10)._levels_to_book(levels)
    assert CountedPrice.hashes == 3276, 'redundant existence lookup per nonzero level'
    assert len(book) == 3276
    assert book.top(1, reverse=True) == [(4095, 10)]


@pytest.mark.parametrize('levels', [
    (PriceLevel(10, 1), PriceLevel(10, 2)),
    (PriceLevel(10, 1), PriceLevel(11, 0), PriceLevel(10, 2)),
    (PriceLevel(10, 0), PriceLevel(10, 1), PriceLevel(10, 2), PriceLevel(10, 0)),
])
def test_bulk_duplicate_rejection_never_returns_overwritten_book(levels):
    with pytest.raises(RealtimeContractError, match='duplicate price level'):
        L2Fitter(max_depth=10)._levels_to_book(levels)


def test_bulk_capacity_rejection_does_not_iterate_or_hash_input():
    class NoVisit(tuple):
        def __iter__(self):
            raise AssertionError('capacity must be checked before reading levels')

    levels = NoVisit([PriceLevel(1, 1)] * 4097)
    with pytest.raises(RealtimeContractError, match='capacity'):
        L2Fitter(max_depth=10)._levels_to_book(levels)
