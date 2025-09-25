from flask_caching import Cache
from collections import OrderedDict


class LRUCache:
    """Simple LRU cache"""

    def __init__(self, max_size=25):
        self.max_size = max_size
        self.cache = OrderedDict()

    def get(self, key):
        if key in self.cache:
            # Move to end (most recently used)
            self.cache.move_to_end(key)
            return self.cache[key]
        return None

    def set(self, key, value):
        if key in self.cache:
            # Update existing key, move to end
            self.cache[key] = value
            self.cache.move_to_end(key)
        else:
            # Add new key
            self.cache[key] = value
            if len(self.cache) > self.max_size:
                # Remove least recently used
                self.cache.popitem(last=False)

    def size(self):
        return len(self.cache)


class CacheSingleton:
    _instance = None
    _cache = None
    _lru_cache = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(CacheSingleton, cls).__new__(cls)
        return cls._instance

    @classmethod
    def init_cache(cls, app):
        if cls._cache is None:
            # Simple in-memory cache
            cls._cache = Cache(app, config={"CACHE_TYPE": "SimpleCache"})

            # Initialize LRU cache for time-based data (25 entries)
            cls._lru_cache = LRUCache(max_size=25)

    @classmethod
    def get_cache(cls):
        if cls._cache is None:
            raise RuntimeError("Cache not initialized. Call init_cache first.")
        return cls._cache

    @classmethod
    def get_lru_cache(cls):
        if cls._lru_cache is None:
            raise RuntimeError("Cache not initialized. Call init_cache first.")
        return cls._lru_cache
