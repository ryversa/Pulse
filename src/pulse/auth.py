"""Authentication, tenant-scoped RBAC, field-level redaction and rate limiting.

* API keys are stored only as SHA-256 digests; lookup is by digest.
* A ``Principal`` is always bound to exactly one tenant. The tenant is **never**
  read from request bodies, so cross-tenant access is structurally impossible
  rather than checked case-by-case.
* Roles map to permissions; sensitive payload fields are redacted unless the
  principal holds ``pii:read`` (field-level authorization on read paths).
* A per-tenant token bucket bounds write cost (events, not requests).
"""
from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from typing import Any

ROLE_PERMISSIONS: dict[str, frozenset[str]] = {
    "writer": frozenset({"events:write"}),
    "analyst": frozenset({"events:read", "aggregates:read"}),
    "auditor": frozenset({"events:read", "aggregates:read", "stream:read", "pii:read"}),
    "admin": frozenset({"events:write", "events:read", "aggregates:read", "stream:read", "pii:read", "metrics:read"}),
}
PII_FIELDS = frozenset({"email", "phone", "ip", "name", "address"})
REDACTED = "***"


@dataclass(frozen=True)
class Principal:
    tenant: str
    subject: str
    roles: frozenset[str]

    @property
    def permissions(self) -> frozenset[str]:
        return frozenset().union(*(ROLE_PERMISSIONS.get(r, frozenset()) for r in self.roles))

    def can(self, permission: str) -> bool:
        return permission in self.permissions


def _digest(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


class KeyStore:
    def __init__(self) -> None:
        self._by_digest: dict[str, Principal] = {}

    def add(self, api_key: str, tenant: str, subject: str, roles: list[str]) -> None:
        unknown = set(roles) - ROLE_PERMISSIONS.keys()
        if unknown:
            raise ValueError(f"unknown roles: {sorted(unknown)}")
        self._by_digest[_digest(api_key)] = Principal(tenant, subject, frozenset(roles))

    def authenticate(self, api_key: str | None) -> Principal | None:
        if not api_key:
            return None
        # Lookup is by SHA-256 of the presented key, so timing reveals nothing about stored keys.
        return self._by_digest.get(_digest(api_key))

    @classmethod
    def from_spec(cls, spec: str) -> "KeyStore":
        """spec: ``key:tenant:subject:role1|role2,key2:...``"""
        ks = cls()
        for part in filter(None, (s.strip() for s in spec.split(","))):
            key, tenant, subject, roles = part.split(":")
            ks.add(key, tenant, subject, roles.split("|"))
        return ks


def redact(principal: Principal, payload: dict[str, Any]) -> dict[str, Any]:
    if principal.can("pii:read"):
        return payload
    return {k: (REDACTED if k in PII_FIELDS else v) for k, v in payload.items()}


@dataclass
class TokenBucket:
    rate: float  # tokens / second
    burst: float
    tokens: float = field(init=False)
    updated: float = field(init=False)

    def __post_init__(self) -> None:
        self.tokens, self.updated = self.burst, time.monotonic()

    def take(self, cost: float) -> float:
        """Return 0 if allowed, otherwise seconds until ``cost`` would be available."""
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.updated) * self.rate)
        self.updated = now
        if cost <= self.tokens:
            self.tokens -= cost
            return 0.0
        return (cost - self.tokens) / self.rate


class TenantLimiter:
    def __init__(self, rate: float, burst: float) -> None:
        self.rate, self.burst = rate, burst
        self._buckets: dict[str, TokenBucket] = {}

    def check(self, tenant: str, cost: int) -> float:
        b = self._buckets.setdefault(tenant, TokenBucket(self.rate, self.burst))
        return b.take(cost)
