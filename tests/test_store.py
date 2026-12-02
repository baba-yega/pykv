import pytest

from pykv.store import KVStore


def test_set_and_get(store):
    store.set("name", "ada")
    assert store.get("name") == "ada"


def test_get_missing_key_returns_none(store):
    assert store.get("missing") is None


def test_set_overwrites_value(store):
    store.set("k", "1")
    store.set("k", "2")
    assert store.get("k") == "2"
    assert len(store) == 1


def test_delete_returns_number_of_removed_keys(store):
    store.set("a", "1")
    store.set("b", "2")
    assert store.delete("a", "b", "c") == 2
    assert store.get("a") is None


def test_exists(store):
    store.set("a", "1")
    assert store.exists("a")
    assert not store.exists("b")


def test_key_expires_after_ttl(store, clock):
    store.set("session", "abc", ttl=10)
    clock.advance(9)
    assert store.get("session") == "abc"
    clock.advance(1)
    assert store.get("session") is None
    assert store.stats.expired == 1


def test_ttl_values(store, clock):
    assert store.ttl("missing") == -2
    store.set("forever", "x")
    assert store.ttl("forever") == -1
    store.set("temp", "x", ttl=10)
    clock.advance(2.5)
    assert store.ttl("temp") == 8  # rounded up


def test_set_without_ttl_clears_existing_ttl(store, clock):
    store.set("k", "1", ttl=5)
    store.set("k", "2")
    clock.advance(10)
    assert store.get("k") == "2"


def test_invalid_ttl_raises(store):
    with pytest.raises(ValueError):
        store.set("k", "v", ttl=0)


def test_expire_on_missing_key(store):
    assert store.expire("nope", 10) is False


def test_expire_sets_ttl(store, clock):
    store.set("k", "v")
    assert store.expire("k", 5) is True
    clock.advance(5)
    assert not store.exists("k")


def test_expire_at_in_the_past_deletes_key(store, clock):
    store.set("k", "v")
    assert store.expire_at("k", clock() - 1) is True
    assert not store.exists("k")


def test_lru_eviction_removes_least_recently_used(clock):
    store = KVStore(max_keys=3, clock=clock)
    store.set("a", "1")
    store.set("b", "2")
    store.set("c", "3")
    store.set("d", "4")  # "a" is the oldest, so it gets evicted
    assert store.keys() == ["b", "c", "d"]
    assert store.stats.evictions == 1


def test_get_refreshes_recency(clock):
    store = KVStore(max_keys=3, clock=clock)
    store.set("a", "1")
    store.set("b", "2")
    store.set("c", "3")
    store.get("a")  # now "b" is the least recently used
    store.set("d", "4")
    assert store.get("b") is None
    assert store.get("a") == "1"


def test_invalid_max_keys():
    with pytest.raises(ValueError):
        KVStore(max_keys=0)


def test_incr_missing_key_starts_at_zero(store):
    assert store.incr("counter") == 1
    assert store.incr("counter") == 2
    assert store.get("counter") == "2"


def test_incr_non_integer_raises(store):
    store.set("name", "ada")
    with pytest.raises(ValueError):
        store.incr("name")


def test_incr_keeps_ttl(store, clock):
    store.set("counter", "5", ttl=10)
    store.incr("counter")
    clock.advance(10)
    assert store.get("counter") is None


def test_keys_with_pattern(store):
    for key in ["user:1", "user:2", "order:1"]:
        store.set(key, "x")
    assert sorted(store.keys("user:*")) == ["user:1", "user:2"]
    assert store.keys("nothing*") == []


def test_keys_skips_expired(store, clock):
    store.set("a", "1", ttl=1)
    store.set("b", "2")
    clock.advance(2)
    assert store.keys() == ["b"]


def test_sweep_removes_expired_keys_without_reading_them(store, clock):
    store.set("a", "1", ttl=1)
    store.set("b", "2", ttl=100)
    store.set("c", "3")
    clock.advance(5)
    assert store.sweep_expired() == 1
    assert len(store) == 2


def test_flush(store):
    store.set("a", "1", ttl=10)
    store.set("b", "2")
    store.flush()
    assert len(store) == 0


def test_snapshot_is_ordered_oldest_first(store):
    store.set("a", "1")
    store.set("b", "2")
    store.get("a")
    assert [key for key, _, _ in store.snapshot()] == ["b", "a"]


def test_restore_skips_already_expired_entries(store, clock):
    store.set("k", "old")
    store.restore("k", "new", expires_at=clock() - 1)
    assert store.get("k") is None


def test_hit_and_miss_stats(store):
    store.set("a", "1")
    store.get("a")
    store.get("b")
    assert store.stats.hits == 1
    assert store.stats.misses == 1
