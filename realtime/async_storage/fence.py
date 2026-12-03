"""Async adapter for the existing qmt_cluster PostgreSQL effect fence."""
from dataclasses import dataclass
from .metadata import Conflict


@dataclass(frozen=True)
class ClusterFence:
    term: object
    require: object  # async authority.require(term); no blocking network callback
    preparing: bool = False

    async def __call__(self, db):
        term = self.term
        await self.require(term, 'PREPARING' if self.preparing else 'ACTIVE')
        row = await db.fetchrow('SELECT owner_name,owner_epoch,route_epoch,source_epoch,profile,lease '
                                'FROM qmt_cluster.fences WHERE scope=$1 FOR UPDATE', term.scope)
        expected = (term.owner,term.epoch,term.route_epoch,term.source_epoch,term.profile,term.lease)
        if row is None or tuple(row) != expected:
            raise Conflict('PostgreSQL owner/route/source fence differs')
        await self.require(term, 'PREPARING' if self.preparing else 'ACTIVE')

    async def deliver(self, store, effect):
        # Execute the bounded effect while the backend fence is held. Returning
        # permission to a worker and sending later would allow an obsolete owner.
        if store.fence != self:
            raise Conflict('effect gate differs from metadata fence')
        async with store._admission(256):
            async with store._transaction():
                return await effect()
