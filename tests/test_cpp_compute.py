"""Differential checks at the Python/C++ precision and ownership boundary."""
from decimal import Decimal, localcontext
import math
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


def test_native_binary_reports_cpp20_compilation():
    native = native_module()
    assert native.CXX_STANDARD == 20
    assert native.CXX_VERSION >= 202002


@pytest.mark.parametrize('backend', ['auto', 'cpp'])
@pytest.mark.parametrize('old_standard', [None, 17])
def test_cpp17_or_unmarked_binary_is_rejected(backend, old_standard):
    code = """
import sys, types
binary = types.ModuleType('realtime.compute._native')
binary.ABI_REVISION = 1
for name in ('build_price_book', 'top_price_levels', 'project_levels', 'reduce_rollup',
             'encode_price_levels', 'normalize_quantity_levels'):
    setattr(binary, name, lambda *args: None)
if OLD_STANDARD is not None:
    binary.CXX_STANDARD = OLD_STANDARD
sys.modules['realtime.compute._native'] = binary
import realtime.compute
""".replace('OLD_STANDARD', repr(old_standard))
    result = subprocess.run([sys.executable, '-c', code], env=dict(os.environ, DATA_PLATFORM_COMPUTE_BACKEND=backend),
                            capture_output=True, text=True, timeout=20)
    assert result.returncode != 0
    assert 'C++20 compute backend is required' in result.stderr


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


def test_native_price_grid_matches_python_at_ulp_and_precision_boundaries():
    native = native_module()
    from realtime.split_runtime.l2_price_grid import PriceGrid, PriceGridError
    from realtime.streaming.contracts import PriceLevel
    rng = random.Random(271828)
    for tick in ('0.000000001', '0.001', '0.01', '1', '1000000'):
        grid = PriceGrid(tick)
        prices = [0.0, -1.0, float('nan'), float('inf'), 1e30]
        for _ in range(300):
            price = rng.randrange(1, 10**9)*grid.tick
            for _ in range(rng.randrange(7)):
                price = math.nextafter(price, math.inf if rng.randrange(2) else 0)
            prices.append(price)
        for price in prices:
            rows = (SimpleNamespace(price=price, quantity=1),)
            try:
                expected = grid.key(price)
            except PriceGridError as exc:
                with pytest.raises(ValueError, match=str(exc)):
                    native.encode_price_levels(rows, grid.tick, PriceLevel)
            else:
                assert native.encode_price_levels(rows, grid.tick, PriceLevel) == (PriceLevel(expected, 1),)
    with pytest.raises(ValueError, match='duplicate normalized price'):
        native.encode_price_levels((PriceLevel(29.81, 1), PriceLevel(29.810000000000002, 2)), 0.01, PriceLevel)


@pytest.mark.parametrize('scale', [1, 100])
def test_native_quantity_batch_preserves_exact_integral_and_decimal_paths(scale):
    native = native_module()
    from realtime.streaming.contracts import PriceLevel
    from realtime.split_runtime.l2_quantity import _shares, QuantityContractError
    for quantity in (0, -0.0, 100, 100.0, 0.29, 0.01, 1.23, 2**53-1, 2**53, 10**100,
                     0.001, True, -1, float('nan'), float('inf')):
        rows = (SimpleNamespace(price=10, quantity=quantity),)
        try:
            expected = _shares(quantity, scale)
        except QuantityContractError as exc:
            with pytest.raises(QuantityContractError, match=str(exc)):
                native.normalize_quantity_levels(rows, scale, PriceLevel, _shares)
        else:
            assert native.normalize_quantity_levels(rows, scale, PriceLevel, _shares) == (PriceLevel(10, expected),)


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
