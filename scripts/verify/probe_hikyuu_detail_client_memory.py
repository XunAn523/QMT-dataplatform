"""Synthetic in-memory SDK container test; no DB, TDX, manager init or table writes.

This tests Python conversion only, NOT the proprietary ClickHouse driver or
Stock's fund-price conversion. Test records are never published as source data.
"""
import importlib.metadata
import json
import math


def verify_rows(rows):
    if len(rows) != 21:
        raise ValueError('SDK conversion changed record multiplicity')
    if len({str(row['datetime']) for row in rows}) != 1:
        raise ValueError('SDK conversion changed equal timestamps')
    for i, row in enumerate(rows):
        if (not math.isclose(float(row['price']), 11.44, rel_tol=0, abs_tol=1e-12)
                or float(row['vol']) != i + 1 or int(row['direct']) != 8):
            raise ValueError('SDK conversion changed values or sequence')
    return dict(rows=21, equal_timestamps_preserved=True,
                sequence_preserved=True, unknown_direction_8_preserved=True)


def probe(hku):
    stamp = hku.Datetime(202610231000)
    # The SDK binds an opaque vector: Python list is not implicitly converted.
    records = hku.TransList()
    for i in range(21):
        records.append(hku.TransRecord(stamp, 11.44, i + 1, 8))
    return dict(numpy=verify_rows(hku.translist_to_np(records)),
                dataframe=verify_rows(hku.translist_to_df(records).to_dict('records')),
                repeat_numpy=verify_rows(hku.translist_to_np(records)))


def main():
    report = dict(production_writes=False, network_requests=0,
                  synthetic_fixture=True, clickhouse_driver_verified=False,
                  stock_fund_price_conversion_runtime_verified=False)
    try:
        version = importlib.metadata.version('hikyuu')
        report['hikyuu_version'] = version
        if version != '2.8.3':
            raise ValueError('Expected reviewed SDK 2.8.3')
        import hikyuu as hku
        report.update(probe(hku))
        report['status'] = 'TDX_DETAIL_SDK_MEMORY_CONVERSION_VERIFIED_NO_DB_WRITES'
    except Exception as exc:
        report.update(status='TDX_DETAIL_SDK_MEMORY_PROBE_REQUIRES_REVIEW_NO_DB_WRITES',
                      error_type=type(exc).__name__, error=str(exc))
        print(json.dumps(report, ensure_ascii=False), flush=True)
        raise SystemExit(1)
    print(json.dumps(report, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
