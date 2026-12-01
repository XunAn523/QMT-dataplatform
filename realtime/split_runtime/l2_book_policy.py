"""Pinned L2-only evidence policy. Unknown contracts never authorize arithmetic."""
from dataclasses import dataclass,field
from decimal import Decimal,InvalidOperation
from hashlib import sha256
from pathlib import Path
import json,os,re,stat
from types import MappingProxyType

PROFILE='event-time-inclusive/same-quantity-unit-v1'
WORKING_PROFILE='event-time-quote-priority/v1'
FEEDS=('l2_quote','l2_order','l2_transaction')


@dataclass(frozen=True)
class L2BookPolicy:
    symbols: tuple
    quantity_units: tuple
    units_verified: bool
    semantics_verified: bool
    snapshot_profile: str | None
    price_ticks: tuple
    approval_ref: str
    evidence_origin: str
    sha256: str
    schema: str='l2-book-policy.v1'
    quantity_scales: tuple=()
    book_quantity_unit: str | None=None
    snapshot_verified: bool=True
    execution_mode: str='PROOF_GATED_V1'
    execution_contract_sha256: str | None=None
    _tick_map: object=field(init=False,repr=False,compare=False)
    _symbols: object=field(init=False,repr=False,compare=False)
    _compatible: bool=field(init=False,repr=False,compare=False)
    _scale_map: object=field(init=False,repr=False,compare=False)

    def __post_init__(self):
        object.__setattr__(self,'_tick_map',MappingProxyType(dict(self.price_ticks)))
        object.__setattr__(self,'_symbols',frozenset(self.symbols))
        object.__setattr__(self,'_compatible',self.units_verified and len({v for _,v in self.quantity_units})==1)
        object.__setattr__(self,'_scale_map',MappingProxyType(dict(self.quantity_scales)))

    @property
    def native_compatible(self):
        return self._compatible

    @property
    def quantity_compatible(self):
        return self.native_compatible if self.schema=='l2-book-policy.v1' else self.units_verified

    def quantity_scale_for(self,feed):
        if feed not in FEEDS:raise ValueError('unknown L2 quantity feed')
        return self._scale_map.get(feed,1)

    def tick(self,symbol):
        return self._tick_map.get(symbol)

    def can_increment(self,symbol):
        if self.working_increment:
            return symbol in self._symbols
        return (symbol in self._symbols and self.quantity_compatible and self.semantics_verified
                and self.snapshot_verified and self.snapshot_profile in (PROFILE,WORKING_PROFILE)
                and self.tick(symbol) is not None)

    @property
    def working_increment(self):
        return (self.execution_mode=='USER_APPROVED_WORKING_V1'
                and self.schema=='l2-book-policy.v2' and self.quantity_compatible
                and self.snapshot_profile==WORKING_PROFILE
                and isinstance(self.execution_contract_sha256,str)
                and len(self.execution_contract_sha256)==64)

    def reasons(self,symbol):
        out=[]
        if not self.units_verified:out.append('NATIVE_UNITS_UNVERIFIED')
        elif not self.quantity_compatible:out.append('NATIVE_UNITS_MISMATCH')
        if self.evidence_origin=='USER_APPROVED_INFERENCE':out.append('UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED')
        if self.snapshot_profile is not None and not self.snapshot_verified:out.append('snapshot_cut_unproven')
        if self.tick(symbol) is None:out.append('PRICE_GRID_UNVERIFIED')
        if not self.can_increment(symbol):out.append('increment_contract_unverified')
        return tuple(out)

    @classmethod
    def unverified(cls,symbols,*,scope_limit=100):
        return cls.from_document(dict(schema='l2-book-policy.v1',symbols=list(symbols),quantity_scale=1,
            quantity_units=dict.fromkeys(FEEDS),units_verified=False,semantics_verified=False,
            snapshot_profile=None,price_ticks={},approval_ref='',evidence_origin='UNVERIFIED',evidence_sha256={}),
            symbols,scope_limit=scope_limit)

    @classmethod
    def from_document(cls,d,symbols,*,allow_synthetic=False,scope_limit=100):
        if type(scope_limit) is not int or not 1<=scope_limit<=10000:
            raise ValueError('bounded L2 policy symbol capacity required')
        fields={'schema','symbols','quantity_scale','quantity_units','units_verified','semantics_verified',
                'snapshot_profile','price_ticks','approval_ref','evidence_origin','evidence_sha256'}
        if not isinstance(d,dict):raise ValueError('exact L2 policy schema required')
        v2=d.get('schema')=='l2-book-policy.v2'
        if v2:fields=(fields-{'quantity_scale','units_verified'})|{'quantity_scales','book_quantity_unit','units_approved','snapshot_verified'}
        if set(d)!=fields or d['schema'] not in ('l2-book-policy.v1','l2-book-policy.v2'):raise ValueError('exact L2 policy schema required')
        if (not isinstance(d['symbols'],list) or not 1<=len(d['symbols'])<=scope_limit or len(set(d['symbols']))!=len(d['symbols'])
                or set(d['symbols'])!=set(symbols) or any(not isinstance(s,str) or not re.fullmatch(r'\d{6}\.(SH|SZ)',s) for s in d['symbols'])):
            raise ValueError('exact approved L2 symbols required')
        if not v2 and (type(d['quantity_scale']) is not int or d['quantity_scale']!=1):raise ValueError('quantity conversion forbidden')
        unit_key='units_approved' if v2 else 'units_verified'
        switches=(unit_key,'semantics_verified','snapshot_verified') if v2 else (unit_key,'semantics_verified')
        if any(type(d[k]) is not bool for k in switches):raise ValueError('explicit proof switches required')
        if d['snapshot_profile'] not in (None,WORKING_PROFILE if v2 else PROFILE):raise ValueError('unapproved snapshot profile')
        units=d['quantity_units'];ticks=d['price_ticks'];proof=d['evidence_sha256']
        if (not isinstance(units,dict) or set(units)!=set(FEEDS)
                or any(v is not None and (not isinstance(v,str) or not 1<=len(v)<=64) for v in units.values())):
            raise ValueError('three explicit native unit declarations required')
        if d[unit_key] and any(v in (None,'UNKNOWN','UNVERIFIED') for v in units.values()):raise ValueError('units proof incomplete')
        scales={}
        if v2:
            scales=d['quantity_scales'];ratios={'LOT_100_SHARES':100,'SHARE':1}
            if (not d['units_approved'] or d['book_quantity_unit']!='SHARE'
                    or not isinstance(scales,dict) or set(scales)!=set(FEEDS)
                    or any(type(scales[f]) is not int or units[f] not in ratios or scales[f]!=ratios[units[f]] for f in FEEDS)):
                raise ValueError('approved exact share normalization required')
        if not isinstance(ticks,dict) or not set(ticks)<=set(symbols):raise ValueError('price tick scope')
        for tick in ticks.values():
            try:value=Decimal(tick) if isinstance(tick,str) else None
            except InvalidOperation:raise ValueError('invalid price grid') from None
            if value is None or not value.is_finite() or not Decimal('0.000000001')<=value<=1000000:raise ValueError('bounded price grid required')
        if (not isinstance(proof,dict) or not set(proof)<={'units','semantics','snapshot','prices'}
                or any(not isinstance(v,str) or not re.fullmatch('[0-9a-f]{64}',v) for v in proof.values())):raise ValueError('invalid proof hashes')
        if d['evidence_origin']=='SYNTHETIC_GOLDEN' and not allow_synthetic:raise ValueError('synthetic proof cannot be loaded in production')
        origins=('UNVERIFIED','SUPPLIER_CONFIRMED','SYNTHETIC_GOLDEN')+ (('USER_APPROVED_INFERENCE',) if v2 else ())
        if d['evidence_origin'] not in origins:raise ValueError('proof origin required')
        if d['evidence_origin']=='USER_APPROVED_INFERENCE' and (d['snapshot_verified'] or d['semantics_verified']):
            raise ValueError('inference cannot verify snapshot coverage or feed semantics')
        needs={name for name,on in (('units',d[unit_key]),('semantics',d['semantics_verified']),
            ('snapshot',d['snapshot_profile'] is not None),('prices',bool(ticks))) if on}
        if (not isinstance(d['approval_ref'],str) or len(d['approval_ref'])>512
                or needs and (d['evidence_origin']=='UNVERIFIED' or not d['approval_ref'].strip() or not needs<=set(proof))):
            raise ValueError('explicit approval and capability proof required')
        body=json.dumps(d,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
        return cls(tuple(sorted(symbols)),tuple(sorted(units.items())),d[unit_key],d['semantics_verified'],
            d['snapshot_profile'],tuple(sorted(ticks.items())),d['approval_ref'],d['evidence_origin'],sha256(body).hexdigest(),
            schema=d['schema'],quantity_scales=tuple(sorted(scales.items())),
            book_quantity_unit=d.get('book_quantity_unit'),
            snapshot_verified=d['snapshot_verified'] if v2 else d['snapshot_profile'] is not None)


def load_policy(symbols,*,env=None,allowed_root=Path('/etc/data-platform/realtime'),scope_limit=100):
    if type(scope_limit) is not int or not 1<=scope_limit<=10000:
        raise ValueError('bounded L2 policy symbol capacity required')
    env=os.environ if env is None else env
    name=env.get('DATA_PLATFORM_L2_BOOK_POLICY');expected=env.get('DATA_PLATFORM_L2_BOOK_POLICY_SHA256')
    if not name:
        if expected:raise ValueError('policy hash requires explicit file')
        if env.get('DATA_PLATFORM_L2_INCREMENT_CONTRACT') or env.get('DATA_PLATFORM_L2_INCREMENT_CONTRACT_SHA256'):
            raise ValueError('working increments require a pinned quantity policy')
        return L2BookPolicy.unverified(symbols,scope_limit=scope_limit)
    path=Path(name)
    if (not path.is_absolute() or path.parent!=allowed_root or path.is_symlink()
            or any(p.is_symlink() for p in path.parents) or not re.fullmatch('[0-9a-f]{64}',expected or '')):
        raise ValueError('pinned nonsymlink L2 policy path required')
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    with os.fdopen(fd,'rb') as stream:
        info=os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or os.name=='posix' and info.st_mode&0o022:raise ValueError('unsafe L2 policy ownership')
        body_limit=max(65536,scope_limit*128)
        body=stream.read(body_limit+1)
    if len(body)>body_limit or sha256(body).hexdigest()!=expected:raise ValueError('L2 policy hash or size mismatch')
    policy=L2BookPolicy.from_document(json.loads(body),symbols,scope_limit=scope_limit)
    from realtime.split_runtime.l2_increment_contract import load_execution
    return load_execution(policy,env=env,allowed_root=allowed_root)
