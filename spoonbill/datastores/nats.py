import base64
import asyncio
import typing
from datetime import timedelta

import cloudpickle
import nats

from spoonbill.datastores.base import KeyValueStore, Strict

NATS_DEFAULT_URL = "nats://localhost:4222"
NATS_DEFAULT_BUCKET = "spoonbill"


class NATSStore(KeyValueStore, Strict):
    """
    NATS JetStream Key-Value store backend.

    Uses nats-py to access NATS JetStream KV buckets with a synchronous dict-like interface.
    Keys are base64-encoded when strict=False to handle non-string types, since NATS KV
    requires keys matching [A-Za-z0-9_\-/=.].
    """

    def __init__(self, bucket: typing.Any, nc: typing.Any = None, loop: typing.Any = None, strict: bool = False):
        """
        Initialize NATSStore.

        :param bucket: NATS JetStream KV bucket object.
        :param nc: NATS connection object.
        :param loop: Event loop for async operations.
        :param strict: If False, encode/decode keys and values with cloudpickle.
                      If True, store strings as-is. Default: False.
        """
        self._store = bucket
        self._nc = nc
        self._loop = loop
        self.strict = strict
        self.as_string = False

    def _encode_key_for_nats(self, key: str) -> str:
        """
        Base64-encode a key to make it NATS-safe.

        NATS KV keys must match [A-Za-z0-9_\-/=.].
        Key must already be encoded by encode_key() if needed.
        """
        if isinstance(key, bytes):
            return base64.urlsafe_b64encode(key).decode().rstrip('=')
        elif isinstance(key, str):
            return base64.urlsafe_b64encode(key.encode()).decode().rstrip('=')
        else:
            raise TypeError(f"Expected str or bytes, got {type(key)}")

    def _decode_key_from_nats(self, encoded_key: str) -> bytes:
        """Decode a base64-encoded key back to its bytes."""
        # Restore padding
        padding = (4 - len(encoded_key) % 4) % 4
        encoded_key_padded = encoded_key + '=' * padding
        return base64.urlsafe_b64decode(encoded_key_padded)

    def _run_async(self, coro):
        """Run async coroutine on persistent event loop."""
        if self._loop is None:
            raise RuntimeError("NATSStore not properly initialized: no event loop")
        return self._loop.run_until_complete(coro)

    def __getitem__(self, item):
        """Get item: decode key, retrieve from NATS, decode value."""
        nats_key = self._encode_key_for_nats(self.encode_key(item))

        async def get():
            try:
                entry = await self._store.get(nats_key)
                return entry.value if entry else None
            except nats.js.errors.KeyNotFoundError:
                return None

        value = self._run_async(get())
        if value is None:
            raise KeyError(item)
        return self.decode_value(value)

    def __setitem__(self, key, value):
        """Set item: encode key and value, store in NATS."""
        nats_key = self._encode_key_for_nats(self.encode_key(key))
        encoded_value = self.encode_value(value)

        async def put():
            await self._store.put(nats_key, encoded_value)

        self._run_async(put())
        return value

    def __contains__(self, item):
        """Check if key exists in NATS."""
        nats_key = self._encode_key_for_nats(self.encode_key(item))

        async def check():
            try:
                await self._store.get(nats_key)
                return True
            except nats.js.errors.KeyNotFoundError:
                return False

        return self._run_async(check())

    def __delitem__(self, key):
        """Delete a key from NATS."""
        nats_key = self._encode_key_for_nats(self.encode_key(key))

        async def delete():
            await self._store.delete(nats_key)

        self._run_async(delete())

    def __len__(self):
        """Return count of keys in NATS bucket."""
        async def count():
            keys_list = await self._store.keys()
            return len(keys_list)

        return self._run_async(count())

    def keys(self, pattern: str = None, limit: int = None, *args, **kwargs):
        """
        Yield keys from NATS bucket.

        Pattern matching not yet implemented for NATS.
        """
        async def list_keys():
            try:
                return await self._store.keys()
            except nats.js.errors.APIError:
                return []

        nats_keys = self._run_async(list_keys())
        for i, nats_key in enumerate(nats_keys):
            if limit and i >= limit:
                break
            try:
                decoded_key = self._decode_key_from_nats(nats_key)
                decoded = self.decode_key(decoded_key)
                yield decoded
            except Exception:
                # Skip keys that cannot be decoded
                pass

    def values(self, keys: list = None, limit: int = None, default=None):
        """Yield values from NATS bucket."""
        if keys:
            for i, key in enumerate(keys):
                if limit and i >= limit:
                    break
                try:
                    yield self.get(key, default)
                except Exception:
                    yield default
        else:
            async def list_values():
                values_list = []
                try:
                    keys_list = await self._store.keys()
                    for key in keys_list:
                        entry = await self._store.get(key)
                        if entry:
                            values_list.append(entry.value)
                except nats.js.errors.APIError:
                    pass
                return values_list

            nats_values = self._run_async(list_values())
            for i, value in enumerate(nats_values):
                if limit and i >= limit:
                    break
                try:
                    yield self.decode_value(value)
                except Exception:
                    pass

    def items(self, conditions: str = None, limit: int = None):
        """Yield (key, value) pairs from NATS bucket."""
        for key, value in self._scan_match(self._iter_items(), conditions=conditions, limit=limit):
            yield key, value

    def _iter_items(self):
        """Internal: iterate raw items from NATS."""
        async def list_items():
            items_list = []
            try:
                keys_list = await self._store.keys()
                for key in keys_list:
                    entry = await self._store.get(key)
                    if entry:
                        items_list.append((key, entry.value))
            except nats.js.errors.APIError:
                pass
            return items_list

        nats_items = self._run_async(list_items())
        for nats_key, value in nats_items:
            try:
                decoded_key = self._decode_key_from_nats(nats_key)
                decoded_key = self.decode_key(decoded_key)
                yield (decoded_key, value)
            except Exception:
                pass

    def get(self, key, default=None):
        """Get value by key, return default if not found."""
        nats_key = self._encode_key_for_nats(self.encode_key(key))

        async def fetch():
            try:
                entry = await self._store.get(nats_key)
                return entry.value if entry else None
            except nats.js.errors.KeyNotFoundError:
                return None

        value = self._run_async(fetch())
        if value is None:
            return default
        return self.decode_value(value)

    def set(self, key, value):
        """Set key-value pair in NATS."""
        self[key] = value
        return True

    def pop(self, key, default=None):
        """Remove and return value, or default if not found."""
        try:
            value = self[key]
            del self[key]
            return value
        except KeyError:
            return default

    def popitem(self):
        """Remove and return an arbitrary (key, value) pair."""
        async def pop_one():
            try:
                keys_list = await self._store.keys()
                for key in keys_list:
                    entry = await self._store.get(key)
                    await self._store.delete(key)
                    if entry:
                        decoded_key = self._decode_key_from_nats(key)
                        decoded_key = self.decode_key(decoded_key)
                        return (decoded_key, self.decode_value(entry.value))
            except nats.js.errors.APIError:
                pass
            raise KeyError("popitem(): bucket is empty")

        return self._run_async(pop_one())

    def delete(self, key):
        """Delete a key from NATS."""
        try:
            del self[key]
            return 1
        except KeyError:
            return 0

    def update(self, d):
        """Update NATS bucket with multiple key-value pairs."""
        async def batch_put():
            for key, value in d.items():
                nats_key = self._encode_key_for_nats(self.encode_key(key))
                encoded_value = self.encode_value(value)
                await self._store.put(nats_key, encoded_value)

        self._run_async(batch_put())
        return True

    def _flush(self):
        """Delete all keys from NATS bucket."""
        async def purge():
            count = 0
            try:
                keys_list = await self._store.keys()
                for key in keys_list:
                    await self._store.delete(key)
                    count += 1
            except nats.js.errors.APIError:
                pass
            return count

        return self._run_async(purge())

    def encode_key(self, key):
        """
        Encode key for NATS storage.

        Strict mode: key must be string, returned as-is.
        Non-strict: cloudpickle-encode any type to bytes.
        """
        if self.strict:
            if not isinstance(key, str):
                raise TypeError(f"strict mode requires string keys, got {type(key)}")
            return key
        return cloudpickle.dumps(key)

    def decode_key(self, key):
        """
        Decode key from NATS storage.

        Strict mode: return string as-is after decoding.
        Non-strict: cloudpickle-decode bytes back to original type.
        """
        if isinstance(key, bytes):
            if self.strict:
                return key.decode()
            return cloudpickle.loads(key)
        if isinstance(key, str):
            return key
        return key

    def encode_value(self, value):
        """
        Encode value for NATS storage.

        Strict mode: string to UTF-8 bytes.
        Non-strict: cloudpickle to bytes.
        """
        if self.strict:
            if isinstance(value, str):
                return value.encode('utf-8')
            raise TypeError(f"strict mode requires string values, got {type(value)}")
        return self.encode(value)

    def decode_value(self, value):
        """
        Decode value from NATS storage.

        Strict mode: UTF-8 bytes to string.
        Non-strict: cloudpickle bytes to original type.
        """
        if value is None:
            return None
        if self.strict:
            if isinstance(value, bytes):
                return value.decode('utf-8')
            return value
        return self.decode(value)

    @classmethod
    def open(cls, url: str = NATS_DEFAULT_URL, bucket: str = NATS_DEFAULT_BUCKET,
             strict: bool = False, ttl: typing.Optional[timedelta] = None,
             **kwargs) -> "NATSStore":
        """
        Open a NATS JetStream KV bucket and return a NATSStore instance.

        Creates bucket if missing.

        :param url: NATS server URL (default: nats://localhost:4222).
        :param bucket: KV bucket name (default: spoonbill).
        :param strict: If False, use cloudpickle encoding. If True, string-only. Default: False.
        :param ttl: Bucket-wide max age for keys. Bucket-level only — applies to every key in the
                    bucket and is fixed at bucket creation time. Ignored if the bucket already exists.
        :param kwargs: Additional options passed to nats.connect().
        :return: NATSStore instance.
        """
        config_kwargs: typing.Dict[str, typing.Any] = {"bucket": bucket}
        if ttl is not None:
            config_kwargs["ttl"] = ttl.total_seconds()

        async def connect_and_open():
            nc = await nats.connect(url, **kwargs)
            js = nc.jetstream()
            try:
                kv = await js.create_key_value(nats.js.api.KeyValueConfig(**config_kwargs))
            except nats.js.errors.APIError:
                kv = await js.key_value(bucket)
            return nc, kv

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            nc, kv = loop.run_until_complete(connect_and_open())
            store = cls(bucket=kv, nc=nc, loop=loop, strict=strict)
            return store
        except Exception:
            loop.close()
            raise

    def add(self, key, value) -> bool:
        """
        Set value only if key does not exist.

        :param key: Key to add.
        :param value: Value to store.
        :return: True if newly added, False if key already existed.
        """
        nats_key = self._encode_key_for_nats(self.encode_key(key))
        encoded_value = self.encode_value(value)

        async def create_only():
            try:
                await self._store.create(nats_key, encoded_value)
                return True
            except (nats.js.errors.KeyWrongLastSequenceError,
                    nats.js.errors.BadRequestError):
                return False

        return self._run_async(create_only())

    def check_and_set(self, key, expected, new) -> bool:
        """
        Atomically replace value only if current value matches expected.

        Optimistic concurrency: reads the current entry's revision, compares
        the encoded value, updates with `last=revision`. NATS rejects the
        update if another writer bumped the revision in between, so the swap
        fails cleanly. Guards a single key only — not a multi-key transaction
        primitive.

        :param key: Key to update.
        :param expected: Value currently expected to be stored under key.
        :param new: New value to write if expected matches.
        :return: True if swap succeeded, False if current value differed,
                 key was missing, or a concurrent writer bumped the revision.
        """
        nats_key = self._encode_key_for_nats(self.encode_key(key))
        encoded_new = self.encode_value(new)
        encoded_expected = self.encode_value(expected)

        async def cas():
            try:
                entry = await self._store.get(nats_key)
            except nats.js.errors.KeyNotFoundError:
                return False
            if entry is None or entry.value != encoded_expected:
                return False
            try:
                await self._store.update(nats_key, encoded_new, last=entry.revision)
                return True
            except (nats.js.errors.KeyWrongLastSequenceError,
                    nats.js.errors.BadRequestError):
                return False

        return self._run_async(cas())

    def cas_set(self, key, patch: dict, max_retries: int = 10) -> dict:
        """
        Atomically merge `patch` into the dict stored at `key`.

        Read-modify-write under NATS revision-based CAS. On revision
        conflict (another writer bumped the key in between), re-reads and
        retries up to `max_retries` times.

        :param key: Key whose value will be merged.
        :param patch: Dict to merge over current value via {**current, **patch}.
        :param max_retries: Max attempts before giving up. Default 10.
        :return: The merged dict actually persisted.
        :raises TypeError: if `patch` is not a dict, or if the existing value
                           at `key` is not a dict.
        :raises RuntimeError: if `max_retries` is exhausted without success.
        """
        if not isinstance(patch, dict):
            raise TypeError(f"patch must be dict, got {type(patch)}")

        nats_key = self._encode_key_for_nats(self.encode_key(key))

        async def cas_merge():
            for attempt in range(max_retries):
                try:
                    entry = await self._store.get(nats_key)
                except nats.js.errors.KeyNotFoundError:
                    entry = None

                if entry is None:
                    merged = dict(patch)
                    encoded_merged = self.encode_value(merged)
                    try:
                        await self._store.create(nats_key, encoded_merged)
                        return merged
                    except (nats.js.errors.KeyWrongLastSequenceError,
                            nats.js.errors.BadRequestError):
                        continue

                current = self.decode_value(entry.value)
                if not isinstance(current, dict):
                    raise TypeError(f"existing value must be dict, got {type(current)}")

                merged = {**current, **patch}
                encoded_merged = self.encode_value(merged)

                try:
                    await self._store.update(nats_key, encoded_merged, last=entry.revision)
                    return merged
                except (nats.js.errors.KeyWrongLastSequenceError,
                        nats.js.errors.BadRequestError):
                    continue

            raise RuntimeError(f"cas_set exhausted {max_retries} retries for key {key}")

        return self._run_async(cas_merge())

    def close(self):
        """Close NATS connection and event loop."""
        if self._nc is not None:
            async def close_conn():
                await self._nc.close()
            try:
                self._loop.run_until_complete(close_conn())
            except Exception:
                pass
        if self._loop is not None:
            self._loop.close()
