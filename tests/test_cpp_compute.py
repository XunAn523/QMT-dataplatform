"""Differential checks at the Python/C++ precision and ownership boundary."""
from decimal import Decimal, localcontext
import os
from pathlib import Path
import random
import subprocess
import sys
from types import SimpleNamespace

import pytest

from realtime.compute import reduce_rollup
from realtime.streaming.l2_fit import _PythonPriceBook


def native_module():
    return pytest.importorskip("realtime.compute._native")


def test_native_price_keys_preserve_integers_and_python_numeric_equality():
    native = native_module()
    keys = [0, -0.0, 1, 1.0, -1.5, 2**53, 2**53+1, 2**63-1,
            float(2**63), -2**63, -float(2**63), 10**100, -(10**100)]
    reference = {}
    for index, price in enumerate(keys):
        quantity = Decimal(index).scaleb(-18)
        reference[price] = quantity
    values, prices = native.build_price_book(tuple(SimpleNamespace(price=p, quantity=q) for p,q in reference.items() if q))
    expected = {p:q for p,q in reference.items() if q}
    assert list(values.items()) == list(expected.items())
    for reverse in (False, True):
        assert native.top_price_levels(values, prices, 100, reverse) == sorted(expected.items(), reverse=reverse)
    assert values[2**53] != values[2**53+1]


def test_native_random_mutations_match_mapping_and_top_views():
    native = native_module()
    rng = random.Random(20261123)
    book, reference = _PythonPriceBook(), {}
    for index in range(2000):
        price = rng.randrange(-100, 500) / 2 if index % 7 else 2**53+rng.randrange(20)
        if rng.randrange(3):
            quantity = Decimal(rng.randrange(1, 100000)).scaleb(-8)
            book[price] = reference[price] = quantity
        else:
            assert book.pop(price, None) == reference.pop(price, None)
        assert list(book.items()) == list(reference.items())
        for reverse in (False, True):
            assert native.top_price_levels(book._values, book._prices, 10, reverse) == sorted(reference.items(), reverse=reverse)[:10]
    with pytest.raises(KeyError):
        book.pop(10**120)
    book.clear()
    assert list(book) == []


def test_native_bulk_does_not_borrow_input_or_snapshot_containers():
    native = native_module()
    quantity = Decimal('0.000000000000000001')
    values = {2**53+1: quantity}
    book, prices = native.build_price_book((SimpleNamespace(price=2**53+1, quantity=quantity),))
    values.clear()
    assert book[2**53+1] is quantity
    snapshot = native.top_price_levels(book, prices, 1, True)
    book[2**53+1] = Decimal('2')
    assert snapshot == [(2**53+1, quantity)]
    assert native.top_price_levels(book, prices, 0, False) == []
    with pytest.raises(ValueError):
        native.top_price_levels(book, prices, -1, False)
    with pytest.raises(ValueError, match='index is inconsistent'):
        native.top_price_levels({}, [1], 1, False)


def test_decimal_reduction_preserves_exact_quantities_and_tie_identity():
    _native = native_module()
    rng = random.Random(127)
    for size in (1, 5, 16, 60, 61):
        bars = tuple(SimpleNamespace(high=Decimal(rng.randrange(1, 100000)).scaleb(-18),
                                     low=Decimal(rng.randrange(1, 100)).scaleb(-18),
                                     volume=Decimal(rng.randrange(1, 10**18)).scaleb(-18),
                                     amount=Decimal(rng.randrange(1, 10**18)).scaleb(18))
                     for _ in range(size))
        with localcontext() as context:
            context.prec = 128
            expected = (max(x.high for x in bars), min(x.low for x in bars),
                        sum((x.volume for x in bars), Decimal(0)),
                        sum((x.amount for x in bars), Decimal(0)))
            assert _native.reduce_rollup(bars) == expected
            assert reduce_rollup(bars) == expected
    first, second = SimpleNamespace(high=Decimal('1.0'), low=Decimal('0.0'), volume=Decimal(0), amount=Decimal(0)), SimpleNamespace(high=Decimal('1.00'), low=Decimal('-0.0'), volume=Decimal(0), amount=Decimal(0))
    result = _native.reduce_rollup((first, second))
    assert result[0] is first.high and result[1] is first.low


@pytest.mark.parametrize('mode,broken,success', [
    ('python', False, True), ('auto', False, True), ('cpp', False, False),
    ('auto', True, False), ('cpp', True, False), ('invalid', False, False),
])
def test_backend_selection_requires_explicit_cpp_and_surfaces_broken_binaries(mode, broken, success):
    code = """
import importlib.abc, sys
class BlockNative(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'realtime.compute._native':
            if BROKEN: raise ImportError('binary ABI mismatch')
            raise ModuleNotFoundError('extension absent', name=fullname)
sys.meta_path.insert(0, BlockNative())
from realtime.compute import BACKEND
assert BACKEND == 'python'
""".replace('BROKEN', repr(broken))
    env = dict(os.environ, DATA_PLATFORM_COMPUTE_BACKEND=mode)
    result = subprocess.run([sys.executable, '-c', code], cwd=Path(__file__).resolve().parents[1],
                            env=env, capture_output=True, text=True, timeout=20)
    assert (result.returncode == 0) == success, result.stderr
    if broken:
        assert 'binary ABI mismatch' in result.stderr


def test_explicit_native_import_does_not_change_python_backend_selection():
    native_module()
    code = """
import realtime.compute as compute
import realtime.compute._native
assert compute.BACKEND == 'python'
assert compute._extension is None
"""
    result = subprocess.run([sys.executable, '-c', code], env=dict(os.environ, DATA_PLATFORM_COMPUTE_BACKEND='python'),
                            capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
