import os
import threading
import uuid
from unittest import mock

import pytest
from spoonbill.datastores.postgres import PostgresStore


POSTGRES_URL = os.environ.get(
    "PG_URL", "postgresql://spoonbill:spoonbill@localhost:5432/spoonbill"
)


def test_postgres_open():
    """Test basic open, set, get, and flush operations."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_basic", strict=False)
    store._flush()

    store[1] = 1
    assert store[1] == 1

    store['test'] = {'1': 1}
    assert store['test'] == {'1': 1}

    store._flush()


def test_postgres_dict():
    """Test full dict-like API."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_dict", strict=False)
    store._flush()

    store['test'] = 'test'
    assert len(store) == 1
    assert store['test'] == store.get('test') == 'test'

    store.set('another', 'another')
    assert 'test' in store  # test contains
    assert 'missing' not in store

    store.set(1, 1)
    assert set(store.keys()) == {'test', 'another', 1}
    assert set(store.values()) == {'test', 'another', 1}
    assert set(store.items()) == {('test', 'test'), ('another', 'another'), (1, 1)}

    assert store.pop('another') == 'another'
    assert len(store) == 2
    assert 'another' not in store

    assert store.update({'test': 'test2', 'another': 'another2'})
    assert len(store) == 3
    assert store.get('test') == 'test2'
    assert store.get('another') == 'another2'

    store._flush()

    store.update({i: i for i in range(10)})
    assert len(store) == 10
    assert list(store.values(list(range(10)))) == list(range(10))
    assert len([1 for _ in store]) == 10  # test iterator

    store['function'] = lambda x: x
    assert store['function'](1) == 1

    store._flush()


def test_postgres_strict():
    """Test strict mode with string keys/values."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_strict", strict=True)
    store._flush()

    store['key1'] = 'value1'
    assert store['key1'] == 'value1'
    assert store.get('key1') == 'value1'

    store['key2'] = 'value2'
    assert len(store) == 2

    assert set(store.keys()) == {'key1', 'key2'}
    assert set(store.values()) == {'value1', 'value2'}
    assert set(store.items()) == {('key1', 'value1'), ('key2', 'value2')}

    assert store.pop('key1') == 'value1'
    assert len(store) == 1

    store._flush()


def test_postgres_delete():
    """Test delete operations."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_delete", strict=False)
    store._flush()

    store['key1'] = 'value1'
    store['key2'] = 'value2'
    assert len(store) == 2

    del store['key1']
    assert len(store) == 1
    assert 'key1' not in store

    store.delete('key2')
    assert len(store) == 0

    store._flush()


def test_postgres_update_batch():
    """Test batch update with transaction."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_batch", strict=False)
    store._flush()

    batch = {'key' + str(i): i for i in range(5)}
    store.update(batch)

    assert len(store) == 5
    for k, v in batch.items():
        assert store[k] == v

    store._flush()


def test_postgres_get_missing():
    """Test get with missing key and default."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_missing", strict=False)
    store._flush()

    assert store.get('missing') is None
    assert store.get('missing', 'default') == 'default'

    store._flush()


def test_postgres_keyerror():
    """Test KeyError on missing key access."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_error", strict=False)
    store._flush()

    with pytest.raises(KeyError):
        _ = store['missing']

    store._flush()


def test_postgres_overwrite():
    """Test overwriting existing key."""
    store = PostgresStore.open(POSTGRES_URL, table="test_kv_overwrite", strict=False)
    store._flush()

    store['key'] = 'value1'
    assert store['key'] == 'value1'

    store['key'] = 'value2'
    assert store['key'] == 'value2'
    assert len(store) == 1

    store._flush()


def test_postgres_invalid_table_name():
    """Test that invalid table names are rejected."""
    with pytest.raises(ValueError):
        PostgresStore.open(POSTGRES_URL, table="123invalid", strict=False)

    with pytest.raises(ValueError):
        PostgresStore.open(POSTGRES_URL, table="test-invalid", strict=False)

    with pytest.raises(ValueError):
        PostgresStore.open(POSTGRES_URL, table="test;drop", strict=False)


def test_postgres_add():
    """add() returns True on first insert, False when key already exists."""
    store = PostgresStore.open(POSTGRES_URL, table="spoonbill_kv_add", strict=False)
    store._flush()
    assert store.add("k1", "v1") is True
    assert store["k1"] == "v1"
    assert store.add("k1", "v2") is False
    assert store["k1"] == "v1"
    store._flush()


def test_postgres_check_and_set():
    """check_and_set() swaps atomically only when current value matches expected."""
    store = PostgresStore.open(POSTGRES_URL, table="spoonbill_kv_cas", strict=False)
    store._flush()
    assert store.check_and_set("missing", "x", "y") is False

    store["counter"] = 5
    assert store.check_and_set("counter", 4, 99) is False
    assert store["counter"] == 5
    assert store.check_and_set("counter", 5, 6) is True
    assert store["counter"] == 6
    store._flush()


def _cas_table():
    return f"spoonbill_cas_set_{uuid.uuid4().hex[:8]}"


def test_postgres_cas_set_creates_when_missing():
    """cas_set on empty table creates the key with the patch dict."""
    store = PostgresStore.open(POSTGRES_URL, table=_cas_table(), strict=False)
    try:
        store._flush()
        result = store.cas_set("k", {"a": 1})
        assert result == {"a": 1}
        assert store["k"] == {"a": 1}
        store._flush()
    finally:
        store.close()


def test_postgres_cas_set_merges_existing():
    """cas_set merges patch into existing dict."""
    store = PostgresStore.open(POSTGRES_URL, table=_cas_table(), strict=False)
    try:
        store._flush()
        store["k"] = {"a": 1}
        result = store.cas_set("k", {"b": 2})
        assert result == {"a": 1, "b": 2}
        assert store["k"] == {"a": 1, "b": 2}
        store._flush()
    finally:
        store.close()


def test_postgres_cas_set_overwrites_keys_in_patch():
    """cas_set patch keys overwrite existing keys."""
    store = PostgresStore.open(POSTGRES_URL, table=_cas_table(), strict=False)
    try:
        store._flush()
        store["k"] = {"a": 1}
        result = store.cas_set("k", {"a": 99})
        assert result == {"a": 99}
        assert store["k"] == {"a": 99}
        store._flush()
    finally:
        store.close()


def test_postgres_cas_set_rejects_non_dict_patch():
    """cas_set raises TypeError if patch is not dict."""
    store = PostgresStore.open(POSTGRES_URL, table=_cas_table(), strict=False)
    try:
        store._flush()
        with pytest.raises(TypeError):
            store.cas_set("k", "not-a-dict")
    finally:
        store.close()


def test_postgres_cas_set_rejects_non_dict_existing():
    """cas_set raises TypeError if existing value is not a dict."""
    store = PostgresStore.open(POSTGRES_URL, table=_cas_table(), strict=False)
    try:
        store._flush()
        store["k"] = "string"
        with pytest.raises(TypeError):
            store.cas_set("k", {"a": 1})
        store._flush()
    finally:
        store.close()


def test_postgres_cas_set_retries_on_concurrent_write():
    """Two concurrent cas_set patches converge — proves retry-on-conflict works.

    Each writer races against the same row. Postgres atomically accepts only
    one UPDATE-WHERE-value per state; the loser sees rowcount=0, re-reads the
    winner's row and re-applies its own patch on top. Final dict must contain
    BOTH patches.
    """
    table = _cas_table()
    store1 = PostgresStore.open(POSTGRES_URL, table=table, strict=False)
    store2 = PostgresStore.open(POSTGRES_URL, table=table, strict=False)
    try:
        store1._flush()
        store1["k"] = {}  # seed so cas_set hits the merge path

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


def test_postgres_cas_set_exhausts_max_retries():
    """cas_set raises RuntimeError when a sneaky writer mutates between every attempt.

    Wraps the store's `cursor()` to inject a write from a second connection
    before returning the real cursor. Every SELECT sees a fresh value, every
    UPDATE-WHERE-value finds the row has moved on → rowcount=0 → retry. After
    `max_retries=3`, cas_set raises RuntimeError.
    """
    table = _cas_table()
    store = PostgresStore.open(POSTGRES_URL, table=table, strict=False)
    sneak = PostgresStore.open(POSTGRES_URL, table=table, strict=False)
    try:
        store._flush()
        store["k"] = {"x": 0}

        bump = {"n": 0}

        def bumped_cursor(*args, **kwargs):
            bump["n"] += 1
            sneak["k"] = {"x": bump["n"]}
            return original(*args, **kwargs)

        original = store._store.cursor

        with mock.patch.object(store._store, "cursor", side_effect=bumped_cursor):
            with pytest.raises(RuntimeError):
                store.cas_set("k", {"a": 1}, max_retries=3)
        store._flush()
    finally:
        store.close()
        sneak.close()
