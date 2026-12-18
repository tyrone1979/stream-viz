"""Adapter registry.

Adapters are imported lazily so that a probe run for etcd does not need the
Kafka client installed.
"""

from __future__ import annotations

import importlib

from .base import AdapterUnavailable, Source

_REGISTRY = {
    "kafka": "streamviz_probe.adapters.kafka:KafkaSource",
    "nats": "streamviz_probe.adapters.nats:NatsSource",
    "redis": "streamviz_probe.adapters.redis_:RedisSource",
    "etcd": "streamviz_probe.adapters.etcd:EtcdSource",
    "amqp": "streamviz_probe.adapters.amqp:AmqpSource",
    "mqtt": "streamviz_probe.adapters.mqtt:MqttSource",
    "rocketmq": "streamviz_probe.adapters.rocketmq_:RocketMqSource",
    "spark": "streamviz_probe.adapters.pipeline:SparkSource",
    "flink": "streamviz_probe.adapters.pipeline:FlinkSource",
    "loopback": "streamviz_probe.adapters.loopback:LoopbackSource",
}


def names() -> list[str]:
    return sorted(_REGISTRY)


def get(name: str) -> type[Source]:
    if "+" in name:  # mutant adapter: "kafka+silent_drop"
        base_name, mutant = name.split("+", 1)
        from streamviz_probe import mutants as mutants_mod
        return mutants_mod.wrap(get(base_name), mutant)
    if name not in _REGISTRY:
        raise KeyError(f"unknown adapter {name!r}; known: {', '.join(names())}")
    mod_name, cls_name = _REGISTRY[name].split(":")
    mod = importlib.import_module(mod_name)
    return getattr(mod, cls_name)


__all__ = ["Source", "AdapterUnavailable", "get", "names"]
