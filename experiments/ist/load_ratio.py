"""Offered-load ratio taken from the sender and the consumer tick.

Two of the four datagrams in each recorded frame (spectrum and waveform)
enter the frame FIFO. Audio is parsed and does not. The consumer tick is the
same quantity ``DrainThread`` waits on:

    tick_s = max(1 / refresh_hz, consumer_delay_ms / 1000)

Service capacity is how many frame packets per second fill the FIFO exactly
once per tick, assuming the tick drains it:

    service_pps = capacity / tick_s
    offered_load_ratio = frame_packets_per_second / service_pps
"""

from __future__ import annotations

DISPLAY_PACKET_FRACTION = 0.5


def tick_s(refresh_hz: float, consumer_delay_ms: float) -> float:
    return max(1.0 / refresh_hz, consumer_delay_ms / 1000.0)


def frame_pps(rate_mbps: float, average_packet_bytes: float) -> float:
    total_pps = rate_mbps * 1e6 / (average_packet_bytes * 8.0)
    return total_pps * DISPLAY_PACKET_FRACTION


def service_pps(capacity: int, refresh_hz: float, consumer_delay_ms: float) -> float:
    return capacity / tick_s(refresh_hz, consumer_delay_ms)


def offered_load_ratio(
    rate_mbps: float,
    average_packet_bytes: float,
    capacity: int,
    refresh_hz: float,
    consumer_delay_ms: float,
) -> float:
    return frame_pps(rate_mbps, average_packet_bytes) / service_pps(
        capacity, refresh_hz, consumer_delay_ms
    )


def rate_mbps_for_ratio(
    ratio: float,
    average_packet_bytes: float,
    capacity: int,
    refresh_hz: float,
    consumer_delay_ms: float,
) -> float:
    total_pps = (
        ratio * service_pps(capacity, refresh_hz, consumer_delay_ms)
        / DISPLAY_PACKET_FRACTION
    )
    return total_pps * average_packet_bytes * 8.0 / 1e6
