"""MQTT adapter (mosquitto, via paho-mqtt).

One topic per run.  MQTT is a broker with its own delivery promise and it is a
useful contrast to the log-based systems: at QoS 0 the broker may discard for a
slow subscriber without telling anyone, at QoS 1 it retries within an in-flight
window.  Both are real behaviour of a system people run dashboards on, so the
adapter reports what arrived and lets the checks decide.

The broker's queue limits (``max_queued_messages``, ``max_inflight_messages``)
are configuration, not behaviour the probe can infer; the campaign records them
alongside the numbers.
"""

from __future__ import annotations

import collections
import threading
import time
import uuid

from .. import wire
from .base import AdapterUnavailable, OnSample, Source


class MqttSource(Source):
    name = "mqtt"
    requires = ("paho.mqtt.client",)

    def __init__(self, address: str, **options):
        super().__init__(address, **options)
        self.topic = options.get("stream") or f"sv/{uuid.uuid4().hex[:8]}"
        self.qos = int(options.get("qos", 1))
        self.client_id = options.get("client_id") or f"svprobe-{uuid.uuid4().hex[:8]}"
        self._client = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._buf: collections.deque = collections.deque()
        self._lock = threading.Lock()
        self._connected = threading.Event()
        self.published = 0
        self.publish_errors = 0
        self.received = 0
        self.connect_error = ""
        self.warmup_s = -1.0

    def open(self) -> None:
        try:
            import paho.mqtt.client as mqtt
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[mqtt]'") from exc

        # paho 2.x renamed the callback contract; 1.6 is still common in distros.
        try:
            self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                       client_id=self.client_id, clean_session=True)
        except (AttributeError, TypeError):
            self._client = mqtt.Client(client_id=self.client_id, clean_session=True)
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message
        self._client.reconnect_delay_set(1, 2)

        host, _, port = self.address.partition(":")
        self._client.connect_async(host or "localhost", int(port or 1883), keepalive=30)
        self._client.loop_start()
        if not self._connected.wait(15.0):
            raise RuntimeError(f"mqtt: no CONNACK from {self.address} {self.connect_error}")
        self._client.subscribe(self.topic, qos=self.qos)
        self._prime_fetch()

    def _on_connect(self, _client, _userdata, _flags, reason_code, _properties=None) -> None:
        code = getattr(reason_code, "value", reason_code)
        if code not in (0, "Success"):
            self.connect_error = f"CONNACK {code}"
        self._connected.set()

    def _on_message(self, _client, _userdata, message) -> None:
        self.received += 1
        with self._lock:
            self._buf.append((message.payload, time.time()))

    def _drain_sentinel(self, sentinel: bytes, budget: float) -> bool:
        t0 = time.time()
        while time.time() - t0 < budget:
            with self._lock:
                for i, (raw, _ts) in enumerate(self._buf):
                    if raw == sentinel:
                        del self._buf[i]
                        return True
            time.sleep(0.01)
        return False

    def _prime_fetch(self, budget: float = 10.0) -> None:
        """Subscribe, then make one frame come back before the sink exists.

        ``subscribe()`` is asynchronous: the SUBACK may arrive after the first
        hundred publishes, and those frames are simply not delivered to us because
        the subscription did not exist yet.  Waiting for a sentinel turns that into
        a start-up cost (``warmup_s``) instead of a phantom loss.
        """
        sentinel = wire.warmup(time.time())
        t0 = time.time()
        while time.time() - t0 < budget:
            self._client.publish(self.topic, payload=sentinel, qos=self.qos)
            if self._drain_sentinel(sentinel, 0.5):
                self.warmup_s = round(time.time() - t0, 3)
                return
        raise RuntimeError(f"mqtt: no frame came back on {self.topic} at qos {self.qos}; "
                           f"refusing to report this run as system loss")

    def publish(self, batch: list[bytes]) -> None:
        for raw in batch:
            info = self._client.publish(self.topic, payload=raw, qos=self.qos)
            if info.rc != 0:
                self.publish_errors += 1
            else:
                self.published += 1

    def start_consume(self, on_sample: OnSample) -> None:
        def loop() -> None:
            # Keep handing frames over until stopped *and* empty: a frame the client
            # already received belongs to the sink, not to the system's loss.
            while True:
                batch = []
                with self._lock:
                    while self._buf:
                        batch.append(self._buf.popleft())
                for raw, ts in batch:
                    if len(raw) < wire.HEADER_SIZE:
                        continue
                    on_sample(raw, ts)
                if not batch:
                    if self._stop.is_set():
                        return
                    time.sleep(0.002)

        self._thread = threading.Thread(target=loop, name="mqtt-consume", daemon=True)
        self._thread.start()

    def close(self) -> None:
        try:
            self._client.disconnect()
            self._client.loop_stop()
        except Exception:
            pass
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=30.0)

    def stats(self) -> dict:
        return {"published": self.published, "publish_errors": self.publish_errors,
                "received": self.received, "qos": self.qos, "topic": self.topic,
                "warmup_s": self.warmup_s, "connect_error": self.connect_error}
