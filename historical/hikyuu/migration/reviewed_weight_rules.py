"""Evidence-specific weight corrections; never infer corrections for other events."""
import hashlib
import json
from pathlib import Path

RULE_VERSION = '20261103-share-reform-v3'
RULES = {
    ('SH', '600894', 20060417): dict(old=.6607999801635742,
        evidence='https://static.cninfo.com.cn/finalpage/2006-04-28/16998439.PDF'),
    ('SZ', '000523', 20051230): dict(old=.5799999833106995,
        evidence='https://static.cninfo.com.cn/finalpage/2014-04-25/63917295.PDF'),
}

# Kept separate from the original two-key repair's fixed evidence set.
ADDITIONAL_RULES = {
    ('SH', '600861', 20060609): dict(old=.6269999742507935,
        evidence='https://finance.sina.com.cn/stock/t/20060606/0000728984.shtml'),
    ('SH', '600351', 20060216): dict(old=.6499999761581421,
        evidence='https://finance.sina.com.cn/stock/shannounce/20060214/1839549775.shtml'),
}


def rule_hash():
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def correct(row):
    result = dict(row)
    key = row['market'], row['code'], int(row['date'])
    rule = RULES.get(key) or ADDITIONAL_RULES.get(key)
    if rule:
        if float(row['suogu']) not in (0., rule['old']):
            raise ValueError('Reviewed weight source changed: ' + str(key))
        if any(float(row[k]) != 0 for k in ('countAsGift', 'countForSell', 'priceForSell', 'bonus', 'countOfIncreasement')):
            raise ValueError('Reviewed event has unexpected price actions: ' + str(key))
        result['suogu'] = 0
    return result


def require_effective(row, *, delta=False):
    if correct(row) != row:
        raise ValueError('Uncorrected reviewed weight cannot be published')
    if delta and float(row['suogu']) != 0:
        raise ValueError('Unreviewed nonzero suogu delta requires investigation: '
                         + str((row['market'], row['code'], row['date'])))


def assert_repair_clear(control):
    path = Path(control) / 'reviewed-weight-repair-state.json'
    if path.exists() and json.loads(path.read_text())['status'] not in ('VERIFIED',):
        raise ValueError('Weight repair/rollback requires resolution: ' + str(path))
