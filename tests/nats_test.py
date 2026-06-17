import time
import uuid
import threading
from datetime import timedelta
from unittest import mock

import pytest
import nats.js.errors
from spoonbill.datastores.nats import NATSStore


def test_nats_open():
    """Test opening NATS store, setting, getting, and flushing."""
    store = NATSStore.open("nats://localhost:4222", bucket="spoonbill_test", strict=False)
    try:
        store._flush()
        store[1] = 1
        assert store[1] == 1
        store["test"] = {"1": 1}
        assert store["test"] == {"1": 1}
        store._flush()
    finally:
        store.close()


def test_nats_dict():
    """Test full dict-like API: keys, values, items, pop, update, contains, len, iter."""
    store = NATSStore.open("nats://localhost:4222", bucket="spoonbill_test_dict", strict=False)
    try:
        store._flush()
        store["test"] = "test"
        assert len(store) == 1
        assert store["test"] == store.get("test") == "test"

        store.set("another", "another")
        assert "test" in store
        store.set(1, 1)

        keys = set(store.keys())
        assert "test" in keys and "another" in keys and 1 in keys

        values = set(store.values())
        assert "test" in values and "another" in values and 1 in values

        items = set(store.items())
        assert ("test", "test") in items
        assert ("another", "another") in items
        assert (1, 1) in items

        assert store.pop("another") == "another"
        assert len(store) == 2

        store.update({"test": "test2", "another": "another2"})
        assert len(store) == 3
        assert store["test"] == "test2"

        store._flush()
        store.update({i: i for i in range(10)})
        assert len(store) == 10
        assert list(store.values(range(10))) == list(range(10))

        count = 0
        for key in store:
            count += 1
        assert count == 10

        store["function"] = lambda x: x
        assert store["function"](1) == 1

        store._flush()
    finally:
        store.close()


def test_nats_strict():
    """Test strict mode: string keys/values only."""
    store = NATSStore.open("nats://localhost:4222", bucket="spoonbill_test_strict", strict=True)
    try:
        store._flush()
        store["key1"] = "value1"
        assert "key1" in store
        assert store["key1"] == "value1"

        store["key2"] = "value2"
        store["key3"] = "value3"
        assert len(store) == 3
        assert set(store.keys()) == {"key1", "key2", "key3"}

        with pytest.raises(TypeError):
            store[1] = "value"
    finally:
        store.close()


def test_nats_add():
    """add() returns True on first insert, False when key already exists."""
    bucket = f"spoonbill_test_add_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        assert store.add("k1", "v1") is True
        assert store["k1"] == "v1"
        assert store.add("k1", "v2") is False
        assert store["k1"] == "v1"
        store._flush()
    finally:
        store.close()


def test_nats_check_and_set():
    """check_and_set() swaps atomically only when current value matches expected."""
    bucket = f"spoonbill_test_cas_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        assert store.check_and_set("missing", "x", "y") is False

        store["counter"] = 5
        assert store.check_and_set("counter", 4, 99) is False
        assert store["counter"] == 5
        assert store.check_and_set("counter", 5, 6) is True
        assert store["counter"] == 6
        store._flush()
    finally:
        store.close()


def test_nats_ttl():
    """Bucket-wide TTL expires keys after max_age."""
    bucket = f"spoonbill_test_ttl_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open(
        "nats://localhost:4222",
        bucket=bucket,
        strict=False,
        ttl=timedelta(seconds=1),
    )
    try:
        store["fast"] = "gone"
        assert store["fast"] == "gone"
        time.sleep(2.5)
        assert store.get("fast") is None
    finally:
        store._flush()
        store.close()


def test_nats_cas_set_creates_when_missing():
    """cas_set on missing key creates with patch dict."""
    bucket = f"spoonbill_test_cas_set_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        result = store.cas_set("k", {"a": 1})
        assert result == {"a": 1}
        assert store["k"] == {"a": 1}
        store._flush()
    finally:
        store.close()


def test_nats_cas_set_merges_existing():
    """cas_set merges patch into existing dict."""
    bucket = f"spoonbill_test_cas_set_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        store["k"] = {"a": 1}
        result = store.cas_set("k", {"b": 2})
        assert result == {"a": 1, "b": 2}
        assert store["k"] == {"a": 1, "b": 2}
        store._flush()
    finally:
        store.close()


def test_nats_cas_set_overwrites_keys_in_patch():
    """cas_set patch keys overwrite existing keys."""
    bucket = f"spoonbill_test_cas_set_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        store["k"] = {"a": 1}
        result = store.cas_set("k", {"a": 99})
        assert result == {"a": 99}
        assert store["k"] == {"a": 99}
        store._flush()
    finally:
        store.close()


def test_nats_cas_set_rejects_non_dict_patch():
    """cas_set raises TypeError if patch is not dict."""
    bucket = f"spoonbill_test_cas_set_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        with pytest.raises(TypeError):
            store.cas_set("k", "not-a-dict")
        store._flush()
    finally:
        store.close()


def test_nats_cas_set_rejects_non_dict_existing():
    """cas_set raises TypeError if existing value is not dict."""
    bucket = f"spoonbill_test_cas_set_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        store["k"] = "string"
        with pytest.raises(TypeError):
            store.cas_set("k", {"a": 1})
        store._flush()
    finally:
        store.close()


def test_nats_cas_set_retries_on_concurrent_write():
    """Two concurrent cas_set patches converge — proves retry-on-revision-conflict works.

    Both writers race against the same key. NATS lets only one update(last=rev)
    win per revision; the loser sees KeyWrongLastSequenceError, re-reads the
    bumped revision (which now contains the winner's patch) and re-applies its
    own patch on top. Final dict must contain BOTH patches.
    """
    bucket = f"spoonbill_test_cas_set_{uuid.uuid4().hex[:8]}"
    store1 = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    store2 = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store1._flush()
        store1["k"] = {}  # seed so cas_set hits the merge path, not create

        results = {}

        def worker(name, store, patch):
            results[name] = store.cas_set("k", patch)

        t1 = threading.Thread(target=worker, args=("a", store1, {"a": 1}))
        t2 = threading.Thread(target=worker, args=("b", store2, {"b": 2}))
        t1.start(); t2.start()
        t1.join(); t2.join()

        final = store1["k"]
        assert final.get("a") == 1, f"missing 'a': {final}"
        assert final.get("b") == 2, f"missing 'b': {final}"
        store1._flush()
    finally:
        store1.close()
        store2.close()


def test_nats_cas_set_exhausts_max_retries():
    """cas_set raises RuntimeError when max_retries exceeded."""
    bucket = f"spoonbill_test_cas_set_{uuid.uuid4().hex[:8]}"
    store = NATSStore.open("nats://localhost:4222", bucket=bucket, strict=False)
    try:
        store._flush()
        store["k"] = {"x": 1}

        original_update = store._store.update

        async def failing_update(*args, **kwargs):
            raise nats.js.errors.KeyWrongLastSequenceError("conflict")

        with mock.patch.object(store._store, "update", side_effect=failing_update):
            with pytest.raises(RuntimeError):
                store.cas_set("k", {"a": 1}, max_retries=3)

        store._flush()
    finally:
        store.close()
