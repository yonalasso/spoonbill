import time
import uuid
from datetime import timedelta

import pytest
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
