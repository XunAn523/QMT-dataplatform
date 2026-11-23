import unittest

from historical.hikyuu.ingest.freeze_market_minute_plan import ASSET_CODES, STOCK_CODES, build_plan


def candidate(code, category, kind):
    return dict(symbol=code, name=code, category=category, type=kind, valid=1,
                recorded_start=20250101, recorded_end=99999999)


class FreezePlanTests(unittest.TestCase):
    def fixtures(self):
        rows = [candidate(c, 'stock', 1) for c in STOCK_CODES]
        rows += [candidate(c, 'etf' if c in {'510300.SH', '159915.SZ'} else 'index',
                           5 if c in {'510300.SH', '159915.SZ'} else 2) for c in ASSET_CODES]
        used = {r['symbol'] for r in rows}
        for i in range(10000):
            code = f'{i:06d}.SZ'
            if code not in used:
                rows.append(candidate(code, 'stock', 1))
                used.add(code)
            if len(rows) == 8250:
                break
        inventory = dict(status='MARKET_MINUTE_BACKFILL_INVENTORY_NO_WRITES',
            production_writes=False, period='1m', start='2022-01-01', end='2024-03-06',
            candidates=rows, blocked=[])
        completed = [dict(code=code, source_rows=964, encoding_loss_rows=0,
                          replay=(code == '600519.SH'), production_writes=(code != '600519.SH'))
                     for code in STOCK_CODES]
        stock = dict(status='MARKET_MINUTE_PILOT_VERIFIED_EMPTY_SOURCES_RECORDED',
                     production_writes=True, completed=completed)
        assets = {code: dict(status='ASSET_SAMPLE_PUBLISHED_VERIFIED', code=code, day='20240306',
                             source_rows=241, client_readback=True, volume_policy='SOURCE_UNCHANGED')
                  for code in ASSET_CODES}
        return inventory, stock, assets

    def test_plan_keeps_terminal_volume_and_reverse_months(self):
        inventory, stock, assets = self.fixtures()
        plan = build_plan(inventory, stock, assets, {})
        self.assertEqual(plan['volume_policy'], 'SOURCE_UNCHANGED')
        self.assertEqual(plan['windows'][0], dict(start='20240301', end='20240306'))
        self.assertEqual(plan['windows'][-1], dict(start='20220101', end='20220131'))
        self.assertEqual(len(plan['windows']), 27)
        self.assertEqual(plan['provisional_task_count'], 8250 * 27)
        self.assertEqual(len(plan['securities']), 8250)

    def test_old_scaled_pilot_is_never_accepted(self):
        inventory, stock, assets = self.fixtures()
        assets['000001.SH']['volume_policy'] = 'DIVIDE_BY_100'
        with self.assertRaises(ValueError):
            build_plan(inventory, stock, assets, {})

    def test_missing_stock_or_duplicate_catalog_identity_stops(self):
        inventory, stock, assets = self.fixtures()
        inventory['candidates'][-1] = inventory['candidates'][0]
        with self.assertRaises(ValueError):
            build_plan(inventory, stock, assets, {})


if __name__ == '__main__':
    unittest.main()
