"""In-process quote cache."""

from collections import OrderedDict
from dataclasses import replace


class QuoteCache:
    """Bounded LRU whose deadlines are derived from the database clock."""

    def __init__(self, max_entries: int = 8192):
        if max_entries < 1:
            raise ValueError("max_entries must be positive")
        self.max_entries = max_entries
        self._entries: OrderedDict[tuple[str, str], tuple[float, dict]] = OrderedDict()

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

    # Unleased browse quotes can be promoted on another worker process; bound
    # process-local L1 staleness to 15s while keeping full 3h L1 for immutable
    # confirmed leases (`leased_at IS NOT NULL`).
    UNLEASED_L1_TTL_SECONDS = 15.0

    def evict(self, user_id: str, key: str) -> None:
        self._entries.pop((user_id, key), None)

    def put(self, user_id: str, row: dict, started_at: float) -> None:
        from ..quotes import monotonic

        key = (user_id, row["target_key"])
        if row.get("consumed_at") is not None:
            self._entries.pop(key, None)
            return
        ttl = row["remaining_seconds"]
        if row.get("leased_at") is None:
            ttl = min(ttl, self.UNLEASED_L1_TTL_SECONDS)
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
            if same_quote:
                if prev.get("leased_at") is not None and row.get("leased_at") is None:
                    return
            elif prev["locked_at"] > row["locked_at"]:
                return
        self._entries[key] = (deadline, row)
        self._entries.move_to_end(key)
        if len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)
