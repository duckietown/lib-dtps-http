import asyncio
from typing import Tuple
from unittest.mock import Mock

from dtps_http import Bounds, RawData, TopicNameV
from dtps_http.blob_manager import BlobManager
from dtps_http.object_queue import Hub, ObjectQueue
from dtps_http.structures import DataReady


def _data_ready(inline_data: bool) -> Tuple[DataReady, int]:
    """Announce one message, return the announcement and the number of tokens made for it."""

    async def run() -> Tuple[DataReady, int]:
        blob_manager = BlobManager(cleanup_interval=100, forget_forgetting_interval=100)
        topic = TopicNameV.from_dash_sep("topic")
        queue = ObjectQueue(Hub(), topic, Mock(), Bounds.max_length(1), blob_manager)
        raw_data = RawData(content=b"hello", content_type="text/plain")
        await queue.publish(raw_data)
        saved = queue.saved[queue.stored[-1]]
        data_ready = queue.get_data_ready(saved, inline_data=inline_data, content=raw_data.content)
        return data_ready, sum(len(blob.outstanding_tokens) for blob in blob_manager.blobs.values())

    return asyncio.run(run())


def test_inline_data_gets_no_token() -> None:
    data_ready, tokens = _data_ready(inline_data=True)
    assert tokens == 0
    assert data_ready.availability == []
    assert data_ready.chunks_arriving == 1


def test_other_data_gets_one_token() -> None:
    data_ready, tokens = _data_ready(inline_data=False)
    assert tokens == 1
    assert len(data_ready.availability) == 1
    assert data_ready.availability[0].url.startswith(f"./:blobs/{data_ready.digest}/")
