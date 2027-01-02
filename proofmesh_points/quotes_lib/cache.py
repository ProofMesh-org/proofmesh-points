"""In-process quote cache."""

from collections import OrderedDict
from dataclasses import replace


class QuoteCache:
    """Bounded LRU for short-lived unleased browse quotes."""

    # Only unleased browse quotes enter process-local L1, bounded to 15s so
    # promotion or consumption on another worker cannot stay stale for hours.
    # Confirmed leased quotes (`leased_at IS NOT NULL`) and consumed quotes
    # (`consumed_at IS NOT NULL`) are never cached in L1; PostgreSQL is the
    # authoritative source of truth across workers.
    UNLEASED_L1_TTL_SECONDS = 15.0

    def __init__(self, max_entries: int = 8192):
        if max_entries < 1:
            raise ValueError("max_entries must be positive")
        self.max_entries = max_entries
        self._max_generations = max(max_entries * 4, 32768)
        self._entries: OrderedDict[tuple[str, str], tuple[float, dict]] = OrderedDict()
        self._generations: OrderedDict[tuple[str, str], int] = OrderedDict()
        self._evict_seq = 0
        self._floor_seq = 0

    def generation(self, user_id: str, key: str) -> int:
        return self._generations.get((user_id, key), self._floor_seq)

    def get(self, user_id: str, key: str) -> dict | None:
        # Resolve the clock through the original module so overrides still apply.
        from ..quotes import monotonic

        cache_key = (user_id, key)
        entry = self._entries.get(cache_key)
        if entry is None:
            return None
        deadline, quote = entry
        if deadline <= monotonic():
            del self._entries[cache_key]
            return None
        self._entries.move_to_end(cache_key)
        public = quote.get("cached_public")
        if public is not None and not public.cache_hit:
            quote["cached_public"] = replace(public, cache_hit=True)
        return quote

    def evict(self, user_id: str, key: str) -> int:
        cache_key = (user_id, key)
        self._entries.pop(cache_key, None)
        self._evict_seq += 1
        self._generations[cache_key] = self._evict_seq
        self._generations.move_to_end(cache_key)
        if len(self._generations) > self._max_generations:
            _, dropped_seq = self._generations.popitem(last=False)
            if dropped_seq > self._floor_seq:
                self._floor_seq = dropped_seq
        return self._evict_seq

    def put(
        self,
        user_id: str,
        row: dict,
        started_at: float,
        *,
        expected_generation: int | None = None,
    ) -> None:
        from ..quotes import monotonic

        target_key = row["target_key"]
        key = (user_id, target_key)
        if row.get("consumed_at") is not None or row.get("leased_at") is not None:
            self.evict(user_id, target_key)
            return
        if expected_generation is not None and self.generation(user_id, target_key) != expected_generation:
            return
        ttl = min(row["remaining_seconds"], self.UNLEASED_L1_TTL_SECONDS)
        deadline = started_at + ttl
        if deadline <= monotonic():
            return
        existing = self._entries.get(key)
        if existing:
            prev = existing[1]
            same_quote = (
                prev.get("quote_id") is not None
                and prev.get("quote_id") == row.get("quote_id")
            )
            if not same_quote and prev["locked_at"] > row["locked_at"]:
                return
        self._entries[key] = (deadline, row)
        self._entries.move_to_end(key)
        if len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)
