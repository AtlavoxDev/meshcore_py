import asyncio

import pytest

from meshcore.serial_cx import SerialConnection


class _Reader:
    def __init__(self):
        self.frames = []

    async def handle_rx(self, frame):
        self.frames.append(bytes(frame))


def _frame(payload: bytes) -> bytes:
    return b">" + len(payload).to_bytes(2, "little") + payload


async def _feed(chunks):
    cx = SerialConnection("COM_TEST", 115200)
    reader = _Reader()
    cx.set_reader(reader)
    for chunk in chunks:
        cx.handle_rx(bytearray(chunk))
    await asyncio.sleep(0)
    return reader.frames


@pytest.mark.asyncio
async def test_log_text_with_gt_does_not_swallow_frames():
    log = b"[BOOT] SPIFFS -> SD migration: 3 copied, 0 failed, identity ok\r\n"
    frames = await _feed([log + _frame(b"\x05abc") + b"[BOOT] ui ready\r\n" + _frame(b"\x0dxyz")])
    assert frames == [b"\x05abc", b"\x0dxyz"]


@pytest.mark.asyncio
async def test_frame_split_across_chunks():
    data = b"noise " + _frame(b"\x05hello")
    frames = await _feed([data[i:i + 1] for i in range(len(data))])
    assert frames == [b"\x05hello"]


@pytest.mark.asyncio
async def test_zero_length_marker_is_skipped():
    frames = await _feed([b">\x00\x00" + _frame(b"\x05ok")])
    assert frames == [b"\x05ok"]
