"""AMQP (Qpid Proton) sender/receiver helpers for the MEC message broker.

``VideoReceiver`` takes the GStreamer ``appsrc`` (and an optional source-id
filter) as constructor parameters instead of relying on caller globals.
"""
import logging
from threading import Thread

from proton.handlers import MessagingHandler
from proton.reactor import Container

from py5gmeta.common import api, http
from py5gmeta.exceptions import ApiError

logger = logging.getLogger(__name__)


class Receiver(MessagingHandler):
    def __init__(self, url, messages_to_receive=10):
        super().__init__()
        self.url = url
        self._messages_to_receive = messages_to_receive
        self._messages_actually_received = 0
        self._stopping = False

    def on_start(self, event):
        event.container.create_receiver(self.url)

    def on_message(self, event):
        if self._stopping:
            return
        logger.debug("Received: %s", event.message.body)
        self._messages_actually_received += 1
        if self._messages_actually_received == self._messages_to_receive:
            event.connection.close()
            self._stopping = True

    def on_transport_error(self, event):
        raise Exception(event.transport.condition)


class VideoReceiver(Receiver):
    """Push received H.264 frames into a GStreamer ``appsrc``.

    Args:
        appsrc: the GStreamer appsrc element to push buffers into.
        source_id: if set, only frames from this sourceId are forwarded.
    """

    def __init__(self, url, messages_to_receive=10, appsrc=None, source_id=None):
        super().__init__(url, messages_to_receive)
        self.appsrc = appsrc
        self.source_id = source_id
        self.pts = 0

    def on_message(self, event):
        if self._stopping:
            return
        props = event.message.properties
        if self.source_id is not None and props.get("sourceId") != self.source_id:
            return
        if self.appsrc is None:
            logger.warning("VideoReceiver has no appsrc configured; dropping frame")
            return

        from gi.repository import Gst  # optional dependency, imported lazily

        body_size = int(props["body_size"])
        logger.debug("Received video frame of size %s", body_size)
        gst_buffer = Gst.Buffer.new_allocate(None, body_size, None)
        gst_buffer.fill(0, event.message.body)

        framerate = float(props["dataSampleRate"])
        duration = 10**9 / int(framerate / 1.0)
        self.pts += duration
        gst_buffer.pts = self.pts
        gst_buffer.duration = duration
        self.appsrc.emit("push-buffer", gst_buffer)
        self._messages_actually_received += 1

    def on_transport_error(self, event):
        raise Exception(event.transport.condition)


class Sender(MessagingHandler):
    def __init__(self, url, messages):
        super().__init__()
        self.url = url
        self._messages = messages
        self._message_index = 0
        self._sent_count = 0
        self._confirmed_count = 0

    def on_start(self, event):
        event.container.create_sender(self.url)

    def on_sendable(self, event):
        while event.sender.credit and self._sent_count < len(self._messages):
            message = self._messages[self._message_index]
            event.sender.send(message)
            self._message_index += 1
            self._sent_count += 1
            event.sender.close()

    def on_accepted(self, event):
        self._confirmed_count += 1
        if self._confirmed_count == len(self._messages):
            event.connection.close()

    def on_transport_error(self, event):
        raise Exception(event.transport.condition)


def send_with_keep_alive(url, topic, body, dataflow_metadata, auth_headers):
    """Register a dataflow and start a keep-alive for it."""
    r = http.post(url, json=dataflow_metadata, headers=auth_headers)
    if r.status_code != 200:
        raise ApiError(f"Dataflow registration failed: {r.text}", r.status_code)
    data = r.json()
    dataflow_id = data["id"]

    def send_keep_alive():
        api.keep_alive_dataflow(url, dataflow_metadata, dataflow_id, auth_headers)

    thread = Thread(target=send_keep_alive)
    thread.start()


def send(url, topic, content):
    try:
        Container(Sender(url + ":/topic://" + topic, content)).run()
        logger.debug("Message sent.")
    except Exception as e:
        logger.error("Send failed: %s", e)


def receive(amqp_server_url, topic, message_to_receive):
    try:
        Container(Receiver(amqp_server_url + ":/topic://" + topic, message_to_receive)).run()
    except KeyboardInterrupt:
        pass
