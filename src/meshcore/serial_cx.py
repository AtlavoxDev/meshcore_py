"""
mccli.py : CLI interface to MeschCore BLE companion app
"""

import asyncio
import logging
import serial_asyncio_fast as serial_asyncio

# Get logger
logger = logging.getLogger("meshcore")

# Largest companion frame a node sends (MeshCore's BaseSerialInterface
# MAX_FRAME_SIZE is 176; Wadamesh's own client allows 300). A '>' followed by
# a length outside 1..MAX_FRAME_SIZE is log text, not a frame.
MAX_FRAME_SIZE = 300


class SerialConnection:
    def __init__(self, port, baudrate, cx_dly=0.2, is_esp32=True):
        self.port = port
        self.baudrate = baudrate
        self.frame_started = False
        self.frame_size = 0
        self.transport = None
        self.rx_buf = b""
        self.reader = None
        self._disconnect_callback = None
        self.cx_dly = cx_dly
        self._connected_event = asyncio.Event()
        self.is_esp32 = is_esp32  # Controls RTS/DTR behavior

    class MCSerialClientProtocol(asyncio.Protocol):
        def __init__(self, cx):
            self.cx = cx

        def connection_made(self, transport):
            self.cx.transport = transport
            logger.debug('port opened')
            if isinstance(transport, serial_asyncio.SerialTransport) and transport.serial:
                # Only set RTS/DTR for ESP32 devices to prevent reset on connection
                # nRF52 devices break when RTS/DTR is modified
                if self.cx.is_esp32:
                    transport.serial.rts = False  # Prevent ESP32 reset
                    transport.serial.dtr = False  # DTR also triggers ESP32 auto-reset on CH340
            self.cx._connected_event.set()

        def data_received(self, data):
            self.cx.handle_rx(data)

        def connection_lost(self, exc):
            logger.debug('Serial port closed')
            self.cx._connected_event.clear()

            if self.cx._disconnect_callback:
                asyncio.create_task(self.cx._disconnect_callback("serial_disconnect"))

        def pause_writing(self):
            logger.debug("pause writing")

        def resume_writing(self):
            logger.debug("resume writing")

    async def connect(self):
        """
        Connects to the device
        """
        self._connected_event.clear()

        loop = asyncio.get_running_loop()
        await serial_asyncio.create_serial_connection(
            loop,
            lambda: self.MCSerialClientProtocol(self),
            self.port,
            baudrate=self.baudrate,
        )

        await self._connected_event.wait()
        logger.info("Serial Connection started")
        return self.port

    def set_reader(self, reader):
        self.reader = reader

    def handle_rx(self, data: bytearray):
        """Split the serial byte stream into '>' len16 frames.

        Firmware log text shares the port. Bytes outside frames are dropped,
        and a '>' inside log text (e.g. Wadamesh's "SPIFFS -> SD migration")
        whose length field is outside 1..MAX_FRAME_SIZE is skipped, so the
        parser resyncs on the next '>' instead of swallowing every real frame
        that follows as part of a bogus multi-kilobyte "frame".
        """
        self.rx_buf += bytes(data)
        while True:
            if not self.frame_started:
                marker_pos = self.rx_buf.find(b"\x3e")
                if marker_pos == -1:
                    self.rx_buf = b""
                    return
                self.rx_buf = self.rx_buf[marker_pos:]
                if len(self.rx_buf) < 3:
                    return
                size = int.from_bytes(self.rx_buf[1:3], byteorder="little")
                if size == 0 or size > MAX_FRAME_SIZE:
                    logger.debug(f"Skipping '>' with frame length {size} (log text)")
                    self.rx_buf = self.rx_buf[1:]
                    continue
                self.frame_size = size
                self.frame_started = True
                self.rx_buf = self.rx_buf[3:]

            if len(self.rx_buf) < self.frame_size:
                return
            frame = bytearray(self.rx_buf[: self.frame_size])
            self.rx_buf = self.rx_buf[self.frame_size :]
            self.frame_started = False
            if self.reader is not None:
                asyncio.create_task(self.reader.handle_rx(frame))

    async def send(self, data):
        if not self.transport:
            logger.error("Transport not connected, cannot send data")
            return
        size = len(data)
        pkt = b"\x3c" + size.to_bytes(2, byteorder="little") + data
        logger.debug(f"sending pkt : {pkt}")
        self.transport.write(pkt)

    async def disconnect(self):
        """Close the serial connection."""
        if self.transport:
            self.transport.close()
            self.transport = None
            self._connected_event.clear()
            logger.debug("Serial Connection closed")

    def set_disconnect_callback(self, callback):
        """Set callback to handle disconnections."""
        self._disconnect_callback = callback
