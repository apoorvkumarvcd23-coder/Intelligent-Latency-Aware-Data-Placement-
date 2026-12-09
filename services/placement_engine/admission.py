"""Bounded second-touch admission with least-recently-used eviction."""

from collections import OrderedDict


class ReadAdmission:
    def __init__(self, capacity, *, second_touch):
        self.capacity = capacity
        self.second_touch = second_touch
        self.resident = OrderedDict()
        self.recent_misses = OrderedDict()

    def observe(self, key, hit, edge, data):
        """Return the numbers of promoted and evicted datasets."""
        if hit:
            self.resident[key] = None
            self.resident.move_to_end(key)
            return 0, 0

        self.resident.pop(key, None)
        if self.second_touch and key not in self.recent_misses:
            self.recent_misses[key] = None
            if len(self.recent_misses) > self.capacity * 4:
                self.recent_misses.popitem(last=False)
            return 0, 0

        evicted = int(len(self.resident) >= self.capacity)
        if evicted:
            oldest = next(iter(self.resident))
            edge.evict(oldest)
            del self.resident[oldest]
        edge.put(key, data)
        self.resident[key] = None
        self.recent_misses.pop(key, None)
        return 1, evicted
