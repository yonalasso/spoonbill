import re
import typing

import psycopg
from psycopg import sql

from spoonbill.datastores.base import KeyValueStore, Strict


class PostgresStore(KeyValueStore, Strict):
    """PostgreSQL-backed key-value store using a single table with BYTEA columns."""

    def __init__(self, store: typing.Any, strict: bool = False):
        """
        Initialize PostgresStore.

        :param store: psycopg connection object
        :param strict: If False, keys and values are encoded/decoded using cloudpickle.
                      If True, keys and values must be strings (stored as utf-8 bytes).
        """
        self._store = store
        self.strict = strict
        self.as_string = False  # base Strict.encode() returns bytes when False — required for BYTEA columns
        self._table_name = None

    def _validate_table_name(self, table: str) -> bool:
        """Validate table name to prevent SQL injection. Allows A-Za-z0-9_."""
        pattern = r'^[A-Za-z_][A-Za-z0-9_]*$'
        return bool(re.match(pattern, table))

    def add(self, key, value) -> bool:
        """
        Insert key only if it does not already exist.

        :param key: Key to add.
        :param value: Value to store.
        :return: True if newly added, False if key already existed.
        """
        enc_key = self.encode_key(key)
        enc_value = self.encode_value(value)
        with self._store.cursor() as cur:
            cur.execute(
                sql.SQL(
                    "INSERT INTO {} (key, value) VALUES (%s, %s) "
                    "ON CONFLICT (key) DO NOTHING"
                ).format(sql.Identifier(self._table_name)),
                (enc_key, enc_value),
            )
            rowcount = cur.rowcount
        self._store.commit()
        return rowcount == 1

    def cas_set(self, key, patch: dict, max_retries: int = 10) -> dict:
        """
        Atomically merge `patch` into the dict stored at `key`.

        Read-modify-write under Postgres value-CAS:
        `UPDATE ... SET value = %s WHERE key = %s AND value = %s`.
        The WHERE-value compares against the EXACT bytes returned by SELECT
        (not a re-encoded copy), so the contract is literally "row hasn't
        changed since we read it". On rowcount=0 (another writer wrote in
        between), re-reads and retries up to `max_retries` times.

        :param key: Key whose value will be merged.
        :param patch: Dict to merge over current value via {**current, **patch}.
        :param max_retries: Max attempts before giving up. Default 10.
        :return: The merged dict actually persisted.
        :raises TypeError: if `patch` is not a dict, or if the existing value
                           at `key` is not a dict.
        :raises RuntimeError: if `max_retries` is exhausted without success.
        """
        if not isinstance(patch, dict):
            raise TypeError(f"patch must be dict, got {type(patch).__name__}")

        enc_key = self.encode_key(key)
        select_sql = sql.SQL("SELECT value FROM {} WHERE key = %s").format(
            sql.Identifier(self._table_name)
        )
        update_sql = sql.SQL(
            "UPDATE {} SET value = %s WHERE key = %s AND value = %s"
        ).format(sql.Identifier(self._table_name))

        for _ in range(max_retries):
            with self._store.cursor() as cur:
                cur.execute(select_sql, (enc_key,))
                row = cur.fetchone()
            self._store.commit()

            if row is None:
                if self.add(key, dict(patch)):
                    return dict(patch)
                continue

            enc_current = bytes(row[0])
            current = self.decode_value(enc_current)
            if not isinstance(current, dict):
                raise TypeError(
                    f"existing value at {key!r} is not a dict, got {type(current).__name__}"
                )

            merged = {**current, **patch}
            enc_merged = self.encode_value(merged)

            with self._store.cursor() as cur:
                cur.execute(update_sql, (enc_merged, enc_key, enc_current))
                rowcount = cur.rowcount
            self._store.commit()

            if rowcount == 1:
                return merged

        raise RuntimeError(
            f"cas_set exhausted {max_retries} retries for key {key!r}"
        )

    def check_and_set(self, key, expected, new) -> bool:
        """
        Atomically replace value only if current value matches expected.

        :param key: Key to update.
        :param expected: Value currently expected to be stored under key.
        :param new: New value to write if expected matches.
        :return: True if swap succeeded, False if current value differed or key was missing.
        """
        enc_key = self.encode_key(key)
        enc_expected = self.encode_value(expected)
        enc_new = self.encode_value(new)
        with self._store.cursor() as cur:
            cur.execute(
                sql.SQL(
                    "UPDATE {} SET value = %s WHERE key = %s AND value = %s"
                ).format(sql.Identifier(self._table_name)),
                (enc_new, enc_key, enc_expected),
            )
            rowcount = cur.rowcount
        self._store.commit()
        return rowcount == 1

    def __len__(self) -> int:
        """Return count of keys in store."""
        with self._store.cursor() as cur:
            cur.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(
                sql.Identifier(self._table_name)
            ))
            return cur.fetchone()[0]

    def __setitem__(self, key, value):
        """Set key-value pair. Insert or update."""
        enc_key = self.encode_key(key)
        enc_value = self.encode_value(value)
        with self._store.cursor() as cur:
            cur.execute(
                sql.SQL("INSERT INTO {} (key, value) VALUES (%s, %s) "
                        "ON CONFLICT (key) DO UPDATE SET value = %s").format(
                    sql.Identifier(self._table_name)
                ),
                (enc_key, enc_value, enc_value)
            )
        self._store.commit()
        return value

    def __getitem__(self, item):
        """Get value for key."""
        enc_key = self.encode_key(item)
        with self._store.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT value FROM {} WHERE key = %s").format(
                    sql.Identifier(self._table_name)
                ),
                (enc_key,)
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(item)
            return self.decode_value(row[0])

    def __contains__(self, item) -> bool:
        """Check if key exists."""
        enc_key = self.encode_key(item)
        with self._store.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT 1 FROM {} WHERE key = %s").format(
                    sql.Identifier(self._table_name)
                ),
                (enc_key,)
            )
            return cur.fetchone() is not None

    def __delitem__(self, key):
        """Delete key from store."""
        enc_key = self.encode_key(key)
        with self._store.cursor() as cur:
            cur.execute(
                sql.SQL("DELETE FROM {} WHERE key = %s").format(
                    sql.Identifier(self._table_name)
                ),
                (enc_key,)
            )
        self._store.commit()

    def get(self, key, default=None):
        """Get value for key or return default."""
        try:
            return self[key]
        except KeyError:
            return default

    def set(self, key, value):
        """Set key-value pair."""
        self[key] = value
        return True

    def pop(self, key, default=None):
        """Remove and return value for key."""
        try:
            value = self[key]
            del self[key]
            return value
        except KeyError:
            return default

    def delete(self, key):
        """Delete key from store."""
        del self[key]

    def update(self, d: dict):
        """Update store with multiple key-value pairs using a single transaction."""
        with self._store.transaction():
            with self._store.cursor() as cur:
                for key, value in d.items():
                    enc_key = self.encode_key(key)
                    enc_value = self.encode_value(value)
                    cur.execute(
                        sql.SQL("INSERT INTO {} (key, value) VALUES (%s, %s) "
                                "ON CONFLICT (key) DO UPDATE SET value = %s").format(
                            sql.Identifier(self._table_name)
                        ),
                        (enc_key, enc_value, enc_value)
                    )
        return self

    def keys(self, pattern: str = None, limit: int = None, *args, **kwargs):
        """Iterate over keys in store."""
        with self._store.cursor() as cur:
            if limit:
                cur.execute(
                    sql.SQL("SELECT key FROM {} LIMIT %s").format(
                        sql.Identifier(self._table_name)
                    ),
                    (limit,)
                )
            else:
                cur.execute(
                    sql.SQL("SELECT key FROM {}").format(
                        sql.Identifier(self._table_name)
                    )
                )
            for row in cur:
                key = self.decode_key(row[0])
                if pattern is None or self._match_pattern(key, pattern):
                    yield key

    def values(self, keys: list = None, limit: int = None, default=None, *args, **kwargs):
        """Iterate over values in store."""
        if keys:
            for key in keys:
                yield self.get(key, default)
        else:
            with self._store.cursor() as cur:
                if limit:
                    cur.execute(
                        sql.SQL("SELECT value FROM {} LIMIT %s").format(
                            sql.Identifier(self._table_name)
                        ),
                        (limit,)
                    )
                else:
                    cur.execute(
                        sql.SQL("SELECT value FROM {}").format(
                            sql.Identifier(self._table_name)
                        )
                    )
                for row in cur:
                    yield self.decode_value(row[0])

    def items(self, conditions: str = None, limit: int = None, *args, **kwargs):
        """Iterate over (key, value) pairs in store."""
        with self._store.cursor() as cur:
            if limit:
                cur.execute(
                    sql.SQL("SELECT key, value FROM {} LIMIT %s").format(
                        sql.Identifier(self._table_name)
                    ),
                    (limit,)
                )
            else:
                cur.execute(
                    sql.SQL("SELECT key, value FROM {}").format(
                        sql.Identifier(self._table_name)
                    )
                )
            for row in cur:
                key = self.decode_key(row[0])
                value = self.decode_value(row[1])
                if conditions is None or self._match_value(value, conditions):
                    yield key, value

    def _match_pattern(self, key, pattern: str) -> bool:
        """Simple pattern matching for keys (placeholder)."""
        return str(key) == str(pattern)

    def _match_value(self, value, pattern) -> bool:
        """Simple value matching (placeholder)."""
        if isinstance(pattern, str):
            return str(value) == pattern
        return value == pattern

    def _flush(self) -> int:
        """Clear all data from store."""
        count = len(self)
        with self._store.cursor() as cur:
            cur.execute(
                sql.SQL("DELETE FROM {}").format(
                    sql.Identifier(self._table_name)
                )
            )
        self._store.commit()
        return count

    def encode_key(self, key):
        """Encode key to bytes. Strict mode requires str input (utf-8 bytes out)."""
        if self.strict:
            if not isinstance(key, str):
                raise TypeError(f"strict mode requires string keys, got {type(key).__name__}")
            return key.encode('utf-8')
        return self.encode(key)

    def decode_key(self, key):
        """Decode key from bytes. In strict mode, decode utf-8 bytes to string."""
        if self.strict:
            if isinstance(key, bytes):
                return key.decode('utf-8')
            return key
        return self.decode(key)

    def encode_value(self, value):
        """Encode value to bytes. Strict mode requires str input (utf-8 bytes out)."""
        if self.strict:
            if not isinstance(value, str):
                raise TypeError(f"strict mode requires string values, got {type(value).__name__}")
            return value.encode('utf-8')
        return self.encode(value)

    def decode_value(self, value):
        """Decode value from bytes. In strict mode, decode utf-8 bytes to string."""
        if self.strict:
            if isinstance(value, bytes):
                return value.decode('utf-8')
            return value
        return self.decode(value)

    @classmethod
    def open(cls, url: str = "postgresql://spoonbill:spoonbill@localhost:5432/spoonbill",
             table: str = "spoonbill_kv", strict: bool = False, **kwargs) -> "PostgresStore":
        """
        Open a PostgreSQL-backed store.

        :param url: PostgreSQL connection URL
        :param table: Table name for key-value pairs
        :param strict: If True, keys/values are strings; if False, use cloudpickle
        :param kwargs: Additional arguments passed to psycopg.connect
        :return: PostgresStore instance
        """
        if not PostgresStore._validate_table_name_static(table):
            raise ValueError(f"Invalid table name: {table}")

        conn = psycopg.connect(url, **kwargs)
        store = cls(store=conn, strict=strict)
        store._table_name = table

        with conn.cursor() as cur:
            cur.execute(sql.SQL(
                "CREATE TABLE IF NOT EXISTS {} ("
                "  key BYTEA PRIMARY KEY,"
                "  value BYTEA NOT NULL"
                ")"
            ).format(sql.Identifier(table)))
        conn.commit()

        return store

    @staticmethod
    def _validate_table_name_static(table: str) -> bool:
        """Static method to validate table name."""
        pattern = r'^[A-Za-z_][A-Za-z0-9_]*$'
        return bool(re.match(pattern, table))

    @classmethod
    def from_connection(cls, connection: typing.Any, table: str = "spoonbill_kv",
                       strict: bool = False, **kwargs) -> "PostgresStore":
        """
        Create store from existing psycopg connection.

        :param connection: psycopg connection object
        :param table: Table name for key-value pairs
        :param strict: If True, keys/values are strings; if False, use cloudpickle
        :return: PostgresStore instance
        """
        if not cls._validate_table_name_static(table):
            raise ValueError(f"Invalid table name: {table}")

        store = cls(store=connection, strict=strict)
        store._table_name = table

        with connection.cursor() as cur:
            cur.execute(sql.SQL(
                "CREATE TABLE IF NOT EXISTS {} ("
                "  key BYTEA PRIMARY KEY,"
                "  value BYTEA NOT NULL"
                ")"
            ).format(sql.Identifier(table)))
        connection.commit()

        return store

    def close(self) -> None:
        """Close the underlying psycopg connection. Safe to call multiple times."""
        if self._store is not None and not self._store.closed:
            self._store.close()

    def __enter__(self) -> "PostgresStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
