"""Read-only coverage of three benchmark indices in prepared Hikyuu HDF5 files."""
import json
from pathlib import Path


ROOT = Path('/data/projects/test_home/data-platform/data/hikyuu/history/prepared')
START, END = 202403070000, 202610100000
SAMPLES = (('SH', '000001'), ('SZ', '399001'), ('BJ', '899050'))
PERIODS = (('DAY', 'merge_fixed_day', 'day'),
           ('1MIN', 'merge_fixed_1min', '1min'),
           ('5MIN', 'merge_fixed_5min', '5min'))


def inspect_dataset(dataset):
    if not dataset.dtype.names or 'datetime' not in dataset.dtype.names:
        raise ValueError('Hikyuu archive node lacks datetime')
    total = in_range = 0
    first = last = range_first = range_last = None
    for offset in range(0, len(dataset), 65536):
        stamps = dataset[offset:offset + 65536]['datetime']
        if len(stamps) == 0:
            continue
        if len(stamps) > 1 and (stamps[1:] < stamps[:-1]).any():
            raise ValueError('Unsorted Hikyuu archive timestamps')
        if last is not None and int(stamps[0]) < last:
            raise ValueError('Unsorted Hikyuu archive chunks')
        first = int(stamps[0]) if first is None else first
        last = int(stamps[-1])
        selected = stamps[(stamps >= START) & (stamps < END)]
        total += len(stamps)
        in_range += len(selected)
        if len(selected):
            range_first = int(selected[0]) if range_first is None else range_first
            range_last = int(selected[-1])
    return dict(rows=total, first=first, last=last, requested_rows=in_range,
                requested_first=range_first, requested_last=range_last)


def main():
    import h5py
    results = []
    for period, folder, suffix in PERIODS:
        for market, code in SAMPLES:
            path = ROOT / folder / (market.lower() + '_' + suffix + '.h5')
            row = dict(period=period, market=market, code=code, path=str(path))
            if not path.is_file():
                row['status'] = 'FILE_MISSING'
            else:
                with h5py.File(path, 'r') as handle:
                    node = '/data/' + market + code
                    if node not in handle:
                        row['status'] = 'NODE_MISSING'
                    else:
                        row.update(status='FOUND', **inspect_dataset(handle[node]))
            results.append(row)
    print(json.dumps(dict(status='INDEX_ARCHIVE_COVERAGE_PROBED_NO_WRITES',
                          production_writes=False, samples=results),
                     ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
