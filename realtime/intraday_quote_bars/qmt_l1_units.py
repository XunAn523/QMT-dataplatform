"""Explicitly approved QMT real-time units, separate from Hikyuu storage units.

The operator must opt in through the runtime manifest. Merely observing source
fields never verifies auction prices, minute coverage or cumulative baselines.
The legacy contract uses rounded native volume. The precise contract uses
user-approved pvolume (shares) / 100; amount remains the original CNY counter.
"""

QMT_L1_NATIVE_UNITS = 'qmt-l1-native-lots-cny.v1'
QMT_L1_PRECISE_UNITS = 'qmt-l1-pvolume-lots-cny.v2'
QMT_L1_UNIT_CONTRACTS = (QMT_L1_NATIVE_UNITS,QMT_L1_PRECISE_UNITS)


def validate_l1_unit_contract(value):
    if value not in ('UNVERIFIED', *QMT_L1_UNIT_CONTRACTS):
        raise ValueError('unapproved L1 unit contract')
    return value


def bar_unit_metadata(contract):
    native = contract in QMT_L1_UNIT_CONTRACTS
    result=dict(unit_contract=contract, volume_unit='lot' if native else None,
                amount_unit='CNY' if native else None)
    if contract==QMT_L1_PRECISE_UNITS:result['volume_basis']='pvolume/100'
    return result
