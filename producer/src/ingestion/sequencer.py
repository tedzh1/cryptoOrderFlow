import asyncio
import json
import logging
from collections import deque

import websockets

from marketdata.orderbook_pb2 import OrderBookDelta
from .binance_rest import fetch_snapshot
from .binance_ws import _parse_depth_event
from .config import BINANCE_WS_BASE

logger = logging.getLogger(__name__)


class DepthSequencer:
    """Manages Binance order book synchronization.

    Follows Binance's documented procedure:
    1. Open WebSocket, buffer incoming depth events.
    2. Fetch REST snapshot.
    3. Discard buffered events where final_update_id <= snapshot.last_update_id.
    4. Validate the first remaining event bridges the snapshot
       (first_update_id <= last_update_id + 1 AND final_update_id >= last_update_id + 1).
    5. Forward the snapshot, then apply events sequentially.
    6. If a gap is detected, re-snapshot.
    """

    MAX_BUFFER_SIZE = 1000

    def __init__(self, symbol: str, on_snapshot, on_delta):
        self.symbol = symbol
        self.on_snapshot = on_snapshot
        self.on_delta = on_delta
        self._last_final_update_id = 0

    async def run(self):
        """Main loop: connect, synchronize, and stream."""
        url = f"{BINANCE_WS_BASE}/{self.symbol}@depth@100ms"

        while True:
            try:
                await self._connect_and_sync(url)
            except (websockets.ConnectionClosed, ConnectionError) as e:
                logger.warning(
                    "Depth sequencer disconnected for %s: %s. Reconnecting in 1s...",
                    self.symbol, e,
                )
                await asyncio.sleep(1)

    async def _connect_and_sync(self, url: str):
        """Single connection lifecycle: connect, sync snapshot, stream deltas."""
        buffer = deque()
        synced = False

        logger.info("Sequencer connecting to %s", url)
        async with websockets.connect(url) as ws:
            logger.info("Sequencer connected, buffering events while fetching snapshot...")

            # Start buffering events immediately
            snapshot_task = asyncio.get_event_loop().run_in_executor(
                None, fetch_snapshot, self.symbol
            )

            async for raw_msg in ws:
                data = json.loads(raw_msg)
                delta = _parse_depth_event(data)

                if not synced:
                    buffer.append(delta)

                    if len(buffer) > self.MAX_BUFFER_SIZE:
                        logger.error(
                            "Buffer exceeded %d entries for %s — REST snapshot "
                            "likely stalled. Abandoning and retrying.",
                            self.MAX_BUFFER_SIZE, self.symbol,
                        )
                        snapshot_task.cancel()
                        return

                    # Check if snapshot is ready
                    if snapshot_task.done(): 
                        snapshot = snapshot_task.result()
                        synced = self._sync_buffer(snapshot, buffer)
                        buffer.clear()  # Clear buffer after syncing 
                        if not synced:
                            # Sync failed, reconnect and retry
                            logger.warning("Sync failed, will reconnect and re-snapshot")
                            return
                else:
                    # Normal streaming mode — check for gaps
                    if delta.first_update_id != self._last_final_update_id + 1:
                        logger.error(
                            "Gap detected for %s: expected first_update_id=%d, got %d. Re-syncing.",
                            self.symbol,
                            self._last_final_update_id + 1,
                            delta.first_update_id,
                        )
                        return  # Will reconnect and re-snapshot

                    self._last_final_update_id = delta.final_update_id
                    self.on_delta(delta)

    def _sync_buffer(self, snapshot, buffer: deque) -> bool:
        """Process buffered events against the snapshot. Returns True if sync succeeded."""
        last_update_id = snapshot.last_update_id

        # Discard events that are already reflected in the snapshot
        while buffer and buffer[0].final_update_id <= last_update_id:
            buffer.popleft()

        if not buffer:
            # All buffered events were older than the snapshot.
            # This is fine — we'll just wait for new events.
            logger.info("All buffered events pre-date snapshot, publishing snapshot and waiting for new events")
            self.on_snapshot(snapshot)
            self._last_final_update_id = last_update_id
            return True

        # Validate the first remaining event bridges the snapshot
        first_event = buffer[0]
        if not (first_event.first_update_id <= last_update_id + 1
                and first_event.final_update_id >= last_update_id + 1):
            logger.error(
                "Cannot bridge snapshot (lastUpdateId=%d) with first buffered event "
                "(U=%d, u=%d). Will re-snapshot.",
                last_update_id,
                first_event.first_update_id,
                first_event.final_update_id,
            )
            return False

        # Publish snapshot, then replay buffered events
        logger.info(
            "Sync successful for %s: snapshot lastUpdateId=%d, replaying %d buffered events",
            self.symbol, last_update_id, len(buffer),
        )
        self.on_snapshot(snapshot)
        self._last_final_update_id = last_update_id

        for delta in buffer:
            if delta.first_update_id != self._last_final_update_id + 1:
                logger.error("Gap in buffered events during replay, will re-snapshot")
                return False
            self._last_final_update_id = delta.final_update_id
            self.on_delta(delta)

        return True
