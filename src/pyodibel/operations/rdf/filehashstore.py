"""File-backed N-Triples store keyed by the md5 of an entity URI."""

from __future__ import annotations

import hashlib
import logging
import os
import threading
import time
from collections import OrderedDict

from rdflib import Graph

logger = logging.getLogger(__name__)


def hash_uri(uri: str) -> str:
    """md5 hex of a URI, UTF-8. This is the MovieKG filename stem."""
    return hashlib.md5(uri.encode("utf-8")).hexdigest()


class _LRUWithTTLAndMTime:
    """LRU of (graph, mtime, stored_at). Drops an entry when the file mtime or TTL changes."""

    def __init__(self, maxsize: int = 200_000, ttl: float | None = None):
        self.maxsize = maxsize
        self.ttl = ttl
        self._data: OrderedDict[str, tuple[Graph, float, float]] = OrderedDict()
        self._lock = threading.RLock()

    def get(self, key: str, current_mtime: float) -> Graph | None:
        now = time.time()
        with self._lock:
            item = self._data.get(key)
            if not item:
                return None
            graph, cached_mtime, stored_at = item
            if self.ttl is not None and (now - stored_at) > self.ttl:
                self._data.pop(key, None)
                return None
            if cached_mtime != current_mtime:
                self._data.pop(key, None)
                return None
            self._data.move_to_end(key, last=True)
            return graph

    def put(self, key: str, graph: Graph, current_mtime: float) -> None:
        with self._lock:
            if key in self._data:
                self._data.pop(key, None)
            elif len(self._data) >= self.maxsize:
                self._data.popitem(last=False)
            self._data[key] = (graph, current_mtime, time.time())

    def invalidate(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._data.clear()


class FileHashStore2:
    """One ``<md5(uri)>.nt`` file per entity, with an optional read cache."""

    def __init__(
        self,
        base_dir: str,
        *,
        cache_enabled: bool = False,
        cache_maxsize: int = 200_000,
        cache_ttl: float | None = None,
        cache_return_copy: bool = False,
    ):
        self.base_dir = base_dir
        os.makedirs(self.base_dir, exist_ok=True)
        self.cache_enabled = cache_enabled
        self.cache_return_copy = cache_return_copy
        self._cache = _LRUWithTTLAndMTime(cache_maxsize, cache_ttl)
        self._path_lock = threading.RLock()

    def _path_for(self, uri: str) -> str:
        return os.path.join(self.base_dir, f"{hash_uri(uri)}.nt")

    def store(self, uri: str, graph: Graph) -> None:
        file_path = self._path_for(uri)
        tmp_path = f"{file_path}.tmp"
        with self._path_lock:
            graph.serialize(destination=tmp_path, format="nt")
            os.replace(tmp_path, file_path)
            if self.cache_enabled:
                self._cache.invalidate(file_path)

    def retrieve(self, uri: str, *, use_cache: bool = True) -> Graph:
        file_path = self._path_for(uri)
        try:
            with self._path_lock:
                mtime = os.path.getmtime(file_path) if os.path.exists(file_path) else 0.0

            if self.cache_enabled and use_cache and mtime > 0:
                cached = self._cache.get(file_path, mtime)
                if cached is not None:
                    return self._copy_if_needed(cached)

            graph = Graph() if mtime == 0.0 else Graph().parse(file_path, format="nt")
            if self.cache_enabled and mtime > 0 and use_cache:
                self._cache.put(file_path, graph, mtime)
            return self._copy_if_needed(graph)
        except Exception as exc:
            logger.error("Retrieve failed: %s %s %s", uri, file_path, exc)
            return Graph()

    def exists(self, uri: str) -> bool:
        return os.path.exists(self._path_for(uri))

    def clear_cache(self) -> None:
        self._cache.clear()

    def _copy_if_needed(self, graph: Graph) -> Graph:
        if not self.cache_return_copy:
            return graph
        return Graph(graph.store, graph.identifier)
