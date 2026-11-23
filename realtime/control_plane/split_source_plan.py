"""Offline validation for a proposed split; does not grant ownership or start an SDK.

Side resources are logical owner slots, not separate accounts or SDK sessions.
Labels cannot prove physical or vendor isolation. A transactional cross-topology
lease fence is still required before enabling owners.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class SplitSide:
    source_id: str
    profile: str
    resource: str
    feeds: frozenset[str]

    def __post_init__(self):
        for name in ('source_id', 'profile', 'resource'):
            value = getattr(self, name)
            if not isinstance(value, str) or not value or value != value.strip():
                raise ValueError(f'{name} must be nonempty, canonical text')
        if not isinstance(self.feeds, frozenset) or not self.feeds:
            raise ValueError('feeds must be a nonempty frozenset')


@dataclass(frozen=True)
class SplitSourcePlan:
    l1: SplitSide
    l2: SplitSide
    legacy_owner_active: bool
    account_ref: str
    datacenter_ref: str

    def __post_init__(self):
        if not isinstance(self.l1, SplitSide) or not isinstance(self.l2, SplitSide):
            raise ValueError('both split sides are required')
        for name in ('account_ref', 'datacenter_ref'):
            value = getattr(self, name)
            if not isinstance(value, str) or not value or value != value.strip():
                raise ValueError(f'{name} must be a nonempty canonical reference')
        if self.legacy_owner_active is not False:
            raise ValueError('legacy owner must be explicitly inactive')
        if (self.l1.source_id, self.l2.source_id) != ('qmt-l1', 'qmt-l2'):
            raise ValueError('unexpected split source identity')
        if self.l1.profile.casefold() == self.l2.profile.casefold():
            raise ValueError('split profiles must differ')
        if self.l1.resource.casefold() == self.l2.resource.casefold():
            raise ValueError('split resources must differ')
        if self.l1.feeds != frozenset({'l1_tick'}):
            raise ValueError('L1 side must contain only L1 tick')
        if self.l2.feeds != frozenset({'l2_quote', 'l2_order', 'l2_transaction'}):
            raise ValueError('L2 side must contain exactly the three raw feeds')
