"""Read-only evidence for the early SZ000001 weight omitted by native Stock.get_weight."""
import json
import subprocess

from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER


def main():
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    stock = db.rows("SELECT market,code,startDate,endDate FROM hku_base.stock "
                    "WHERE market='SZ' AND code='000001'")
    finance = db.rows("SELECT market,code,ipo_date,updated_date "
                      "FROM hku_base.stkfinance WHERE market='SZ' AND code='000001'")
    early_weight = db.rows("SELECT * FROM hku_base.stkweight "
                           "WHERE market='SZ' AND code='000001' AND date<=19910403 "
                           "ORDER BY date")
    result = dict(status='PRELISTING_WEIGHT_EVIDENCE_NO_WRITES',
                  production_writes=False, stock=stock, finance=finance,
                  early_weight=early_weight)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
