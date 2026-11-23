"""Exercise installed importer with synthetic bars and an in-memory sink only."""
import ast
import datetime
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace


class Sink:
    def __init__(self):
        self.rows = []

    def create_insert_context(self, *, table, data):
        return dict(table=table, data=data)

    def insert(self, *, context, **kwargs):
        self.rows.extend(context['data'])


def main():
    import hikyuu as hku
    source = Path(hku.__file__).parent / 'data/pytdx_to_clickhouse.py'
    content = source.read_bytes()
    tree = ast.parse(content)
    func = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'import_one_stock_data')
    func.decorator_list = []
    module = ast.Module(body=[func], type_ignores=[])
    # Only this function is compiled: the module's imports and initialization
    # are never executed. All external services are replaced by local objects.
    def fail(*args):
        raise RuntimeError('Importer rejected synthetic sample: ' + str(args))

    namespace = dict(datetime=datetime, Datetime=hku.Datetime,
        to_pytdx_market=lambda market: 1,
        get_table=lambda conn, market, code, ktype: ('scratch.' + ktype, market, code),
        get_last_krecord=lambda conn, table: None,
        guess_day_n_step=lambda value: (0, 1), guess_1min_n_step=lambda value: (0, 1),
        guess_5min_n_step=lambda value: (0, 1),
        TDXParams=SimpleNamespace(KLINE_TYPE_RI_K=9, KLINE_TYPE_1MIN=8, KLINE_TYPE_5MIN=0),
        STOCKTYPE=SimpleNamespace(INDEX=2), hku_debug=lambda *args: None,
        hku_error=fail, hku_warn=fail)
    exec(compile(module, str(source), 'exec'), namespace)
    bar = dict(year=2024, month=3, day=7, hour=9, minute=35,
               open=10.0, high=10.0, low=10.0, close=10.0, vol=123.0, amount=123000.0)
    api = SimpleNamespace(ip='OFFLINE', get_security_bars=lambda *args: [bar.copy()],
                          get_index_bars=lambda *args: [bar.copy()])
    results = []
    for period in ('DAY', '1MIN', '5MIN'):
        sink = Sink()
        result = namespace['import_one_stock_data'](sink, api, 'SH', period,
                    ('SH', '600000', 1, 1), startDate=202403060000)
        if len(sink.rows) != 1 or not result[1]:
            raise RuntimeError('Unexpected importer result')
        row = sink.rows[0]
        results.append(dict(period=period, input_volume=bar['vol'], encoded_volume=row[8],
                            input_amount=bar['amount'], encoded_amount=row[7], encoded_row=row))
    print(json.dumps(dict(status='OFFLINE_INSTALLED_IMPORTER_OBSERVATION', source=str(source),
        sha256=hashlib.sha256(content).hexdigest(), results=results,
        limitations='Synthetic input: confirms encoding only, not upstream volume business units. No database or quote-server connection.'),
        ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
