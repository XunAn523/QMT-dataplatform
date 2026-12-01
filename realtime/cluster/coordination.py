"""etcd control state. Linearizable reads grant authority; lease watches are hints."""

import base64
from dataclasses import asdict, dataclass
import json

import httpx

from realtime.fit_archive.records import canonical, identifier
from .wire import Conflict, hash_id, integer


class Unavailable(RuntimeError):
    """Authority or durability could not be confirmed."""


def b64(value):
    return base64.b64encode(value if isinstance(value, bytes) else value.encode()).decode("ascii")


@dataclass(frozen=True)
class Term:
    scope: str
    owner: str
    epoch: int
    route_epoch: int
    source_epoch: int
    profile: str
    lease: int

    def __post_init__(self):
        identifier(self.scope)
        identifier(self.owner)
        for value in (self.epoch, self.route_epoch, self.source_epoch, self.lease):
            integer(value)
        hash_id(self.profile)


@dataclass(frozen=True)
class State:
    term: Term
    phase: str
    revision: int
    present: bool


class Etcd:
    """JSON gRPC gateway over a bounded HTTP client. Never retries ambiguous mutations."""

    def __init__(self, endpoints, namespace, *, timeout=3, client=None):
        self.endpoints = tuple(endpoint.rstrip("/") for endpoint in endpoints)
        if not self.endpoints:
            raise ValueError("etcd endpoint required")
        self.namespace = f"/qmt/{identifier(namespace)}/"
        self.owned_client = client is None
        self.client = client or httpx.Client(timeout=timeout, trust_env=False)

    def close(self):
        if self.owned_client:
            self.client.close()

    def request(self, path, data, *, read=False):
        for endpoint in self.endpoints:
            try:
                response = self.client.post(endpoint + "/v3/" + path, json=data)
                response.raise_for_status()
                body = response.json()
                if body.get("error"):
                    raise Unavailable("etcd rejected the operation")
                return body
            except (httpx.ConnectError, httpx.ConnectTimeout):
                continue
            except (httpx.HTTPError, ValueError) as exc:
                if not read:
                    raise Unavailable("etcd mutation outcome is unknown") from exc
        raise Unavailable("etcd authority unavailable")

    def keepalive(self, lease):
        for endpoint in self.endpoints:
            try:
                with self.client.stream("POST", endpoint + "/v3/lease/keepalive", json={"ID": str(lease)}) as r:
                    r.raise_for_status()
                    body = json.loads(next(r.iter_lines()))
                    if int(body["result"].get("TTL", 0)) > 0:
                        return
                    raise Conflict("etcd owner lease expired")
            except (httpx.ConnectError, httpx.ConnectTimeout):
                continue
            except (httpx.HTTPError, ValueError, StopIteration, KeyError):
                continue
        raise Unavailable("etcd keepalive unavailable")

    def keys(self, scope):
        prefix = self.namespace + identifier(scope)
        return b64(prefix + "/state"), b64(prefix + "/lease")

    def snapshot(self, scope):
        key, live = self.keys(scope)
        data = self.request("kv/txn", {"success": [
            {"request_range": {"key": key}},
            {"request_range": {"key": live}},
        ]}, read=True)
        state, presence = [row["response_range"].get("kvs", []) for row in data["responses"]]
        if not state:
            return None
        stored = json.loads(base64.b64decode(state[0]["value"]))
        term = Term(**stored["term"])
        if term.scope != scope or stored["phase"] not in {"PREPARING", "FENCED", "ACTIVE"}:
            raise Conflict("invalid stored owner metadata")
        active_lease = bool(presence and presence[0].get("value") == b64(str(term.lease))
                            and int(presence[0].get("lease", 0)) == term.lease)
        return State(term, stored["phase"], int(state[0]["mod_revision"]), active_lease)

    def require(self, term, phase="ACTIVE"):
        state = self.snapshot(term.scope)
        if state is None or state.term != term or state.phase != phase or not state.present:
            raise Conflict("term no longer has requested authority")
        return state

    def _write(self, term, phase, before, *, new=False):
        key, live = self.keys(term.scope)
        compare = [{"key": key, "result": "EQUAL", "target": "CREATE", "create_revision": "0"}]
        if before is not None:
            compare = [{"key": key, "result": "EQUAL", "target": "MOD", "mod_revision": str(before.revision)}]
        success = [{"request_put": {"key": key, "value": b64(canonical(
            {"term": asdict(term), "phase": phase}))}}]
        if new:
            success.append({"request_put": {"key": live, "value": b64(str(term.lease)), "lease": str(term.lease)}})
        else:
            compare.append({"key": live, "result": "EQUAL", "target": "VALUE", "value": b64(str(term.lease))})
        if not self.request("kv/txn", {"compare": compare, "success": success}).get("succeeded"):
            raise Conflict("term transition lost its compare-and-swap")

    def prepare(self, scope, owner, *, route_epoch, source_epoch, profile, ttl=15, replace=None):
        before = self.snapshot(scope)
        epoch = 1
        if before is not None:
            old = before.term
            if before.present and replace != old:
                raise Conflict("an unexpired owner requires explicit handoff")
            if route_epoch < old.route_epoch or source_epoch < old.source_epoch:
                raise Conflict("route and source epochs cannot regress")
            if profile != old.profile and route_epoch <= old.route_epoch:
                raise Conflict("profile changes require a new route epoch")
            epoch = old.epoch + 1
        if not 3 <= integer(ttl) <= 300:
            raise ValueError("lease TTL outside supported range")
        lease = int(self.request("lease/grant", {"TTL": str(ttl)})["ID"])
        term = Term(scope, owner, epoch, route_epoch, source_epoch, profile, lease)
        self._write(term, "PREPARING", before, new=True)
        return term

    def revoke(self, term):
        self.request("lease/revoke", {"ID": str(term.lease)})


class Coordinator:
    def __init__(self, authority, store):
        self.authority = authority
        self.store = store

    def fence(self, term):
        before = self.authority.require(term, "PREPARING")
        self.store.install_fence(term)
        self.authority._write(term, "FENCED", before)

    def activate(self, term):
        before = self.authority.require(term, "FENCED")
        self.store.verify_installed(term)
        self.authority._write(term, "ACTIVE", before)
