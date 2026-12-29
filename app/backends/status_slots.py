"""Bound concurrent Cluster observations across requests to one Store process."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager


class StatusSlots:
    """Let durability borrow idle first-copy capacity without preempting I/O."""

    def __init__(self, limit: int):
        limit = max(1, limit)
        self._free = limit
        self._waiting_first = 0
        self._changed = asyncio.Condition()
        # At six slots this leaves at least four for full observations. Smaller
        # pools keep one for durability. A single slot remains FIFO.
        self._full = asyncio.Semaphore(limit)
        self._first = self._full if limit == 1 else asyncio.Semaphore(min(2, limit - 1))

    @asynccontextmanager
    async def acquire(self, *, first_copy: bool = False) -> AsyncIterator[None]:
        # Only a bounded number of tasks compete on the condition, even if
        # several batches of 200 CIDs arrive together.
        async with (self._first if first_copy else self._full):
            async with self._changed:
                if first_copy:
                    self._waiting_first += 1
                try:
                    await self._changed.wait_for(
                        lambda: self._free > 0 and (first_copy or not self._waiting_first)
                    )
                finally:
                    if first_copy:
                        self._waiting_first -= 1
                        # Cancellation may have removed the last priority waiter.
                        self._changed.notify_all()
                self._free -= 1
            try:
                yield
            finally:
                async with self._changed:
                    self._free += 1
                    self._changed.notify_all()
