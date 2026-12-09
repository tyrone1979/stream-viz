"""Sender entry points. Kept importable so a spawned process can find them."""

from __future__ import annotations


def _root() -> None:
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))


def replay_sender(spec, result_queue) -> None:
    _root()
    from src.open_dataset import send_record

    try:
        result_queue.put(send_record(spec))
    except Exception as exc:  # noqa: BLE001
        result_queue.put({"error": f"{type(exc).__name__}: {exc}"})


def scenario_sender(spec, result_queue) -> None:
    _root()
    from src.scenarios import send_scenario

    try:
        result_queue.put(send_scenario(spec))
    except Exception as exc:  # noqa: BLE001
        result_queue.put({"error": f"{type(exc).__name__}: {exc}"})
