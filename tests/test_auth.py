from pulse.auth import KeyStore, TenantLimiter, redact


def test_keys_are_hashed_and_tenant_bound():
    ks = KeyStore.from_spec("k1:acme:alice:admin,k2:globex:bob:analyst")
    assert ks.authenticate("k1").tenant == "acme"
    assert ks.authenticate("k2").tenant == "globex"
    assert ks.authenticate("nope") is None and ks.authenticate(None) is None
    assert "k1" not in repr(ks._by_digest)


def test_permissions_and_field_level_redaction():
    ks = KeyStore.from_spec("a:acme:analyst:analyst,b:acme:aud:auditor,w:acme:svc:writer")
    payload = {"email": "x@y.com", "plan": "pro"}
    assert redact(ks.authenticate("a"), payload) == {"email": "***", "plan": "pro"}
    assert redact(ks.authenticate("b"), payload) == payload
    assert not ks.authenticate("w").can("events:read")
    assert ks.authenticate("a").can("aggregates:read") and not ks.authenticate("a").can("events:write")


def test_rate_limiter_is_per_tenant():
    lim = TenantLimiter(rate=10, burst=20)
    assert lim.check("a", 20) == 0
    assert lim.check("a", 10) > 0          # a is exhausted
    assert lim.check("b", 20) == 0         # b is unaffected
