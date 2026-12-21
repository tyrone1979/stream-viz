"""Draw the logical path and the physical deployment used in the paper."""

from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch, Patch

OUT = Path(__file__).resolve().parent / "figures"

LOAD = "#eef3ff"
ADAPTER = "#fff6e8"
SYSTEM = "#f4f6f8"
PROBE = "#eaf7ef"
ENGINE = "#f3eefc"
HOST = "#ffffff"


def box(ax, x, y, w, h, text, face, size=8.5):
    patch = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                           linewidth=1.0, edgecolor="#243044", facecolor=face)
    ax.add_patch(patch)
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=size,
            color="#1b1f24", linespacing=1.35)


def arrow(ax, x1, y1, x2, y2):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=10,
                                 linewidth=1.0, color="#243044"))


def architecture():
    fig, ax = plt.subplots(figsize=(10.2, 5.2))
    ax.set_xlim(0, 10.2)
    ax.set_ylim(0, 5.2)
    ax.axis("off")
    ax.set_title("streamviz-probe: one measured path", fontsize=12, pad=8, color="#1b1f24")

    box(ax, 0.25, 2.85, 1.7, 1.15, "recording\nor synthetic\npayload", LOAD)
    box(ax, 2.25, 2.85, 1.7, 1.15, "load generator\nrate, burst,\ntimestamp", LOAD)
    box(ax, 4.25, 2.85, 1.7, 1.15, "transport\nadapter\npublish", ADAPTER)
    box(ax, 6.35, 2.65, 1.85, 1.55, "system\nunder test\nbroker or engine", SYSTEM)
    box(ax, 8.45, 2.85, 1.5, 1.15, "transport\nadapter\nconsume", ADAPTER)

    box(ax, 6.15, 0.85, 2.15, 1.15, "bounded queue\nand fold loop\nadmission policy", PROBE)
    box(ax, 3.55, 0.85, 2.15, 1.15, "checks\nconservation,\nloss, staleness", PROBE)
    box(ax, 0.85, 0.85, 2.15, 1.15, "JSON record\nPASS or FAIL", PROBE)

    arrow(ax, 1.95, 3.42, 2.25, 3.42)
    arrow(ax, 3.95, 3.42, 4.25, 3.42)
    arrow(ax, 5.95, 3.42, 6.35, 3.42)
    arrow(ax, 8.20, 3.42, 8.45, 3.42)
    arrow(ax, 9.20, 2.85, 7.25, 2.00)
    arrow(ax, 6.15, 1.42, 5.70, 1.42)
    arrow(ax, 3.55, 1.42, 3.00, 1.42)

    ax.legend(handles=[
        Patch(facecolor=LOAD, edgecolor="#243044", label="payload and load generator"),
        Patch(facecolor=ADAPTER, edgecolor="#243044", label="transport adapter"),
        Patch(facecolor=SYSTEM, edgecolor="#243044", label="system under test"),
        Patch(facecolor=PROBE, edgecolor="#243044", label="view, checks and record"),
    ], loc="lower center", ncol=4, frameon=False, fontsize=8, bbox_to_anchor=(0.5, -0.02))

    fig.tight_layout()
    fig.savefig(OUT / "architecture.png", dpi=160)
    fig.savefig(OUT / "architecture.pdf")
    plt.close(fig)


def deployment():
    fig, ax = plt.subplots(figsize=(10.6, 6.6))
    ax.set_xlim(0, 10.6)
    ax.set_ylim(0, 6.6)
    ax.axis("off")
    ax.set_title("physical deployment of the recorded campaigns", fontsize=12, pad=6, color="#1b1f24")

    host_face = "#f7f8fa"
    host = FancyBboxPatch((0.22, 1.05), 4.35, 4.85, boxstyle="round,pad=0.02,rounding_size=0.08",
                          linewidth=1.2, edgecolor="#243044", facecolor=host_face)
    ax.add_patch(host)
    ax.text(2.40, 5.62, "probe host   172.17.19.236", ha="center", va="center", fontsize=9.5, color="#1b1f24")
    ax.text(2.40, 5.34, "4 vCPU, 15 GB", ha="center", va="center", fontsize=8, color="#5c6770")

    box(ax, 0.48, 3.85, 3.85, 1.25, "svprobe\nload generator, adapters, sink,\nchecks and JSON record", PROBE, size=8)
    box(ax, 0.48, 1.85, 1.80, 1.45, "Spark 3.5 job\nlocal[2]", ENGINE, size=8)
    box(ax, 2.52, 1.85, 1.80, 1.45, "Flink 1.20 job", ENGINE, size=8)
    ax.text(2.40, 1.42, "engine jobs share the probe host", ha="center", fontsize=7.5, color="#5c6770")

    remote = FancyBboxPatch((6.05, 1.05), 4.35, 4.85, boxstyle="round,pad=0.02,rounding_size=0.08",
                            linewidth=1.2, edgecolor="#243044", facecolor=host_face)
    ax.add_patch(remote)
    ax.text(8.22, 5.62, "system host   172.17.19.239", ha="center", va="center", fontsize=9.5, color="#1b1f24")
    ax.text(8.22, 5.34, "4 vCPU, 15 GB", ha="center", va="center", fontsize=8, color="#5c6770")

    systems = [
        (6.25, 4.05, 1.25, 1.10, "Kafka 3.7\n3 brokers\n:19092"),
        (7.60, 4.05, 1.25, 1.10, "NATS 2.10\n3 nodes\n:4222"),
        (8.95, 4.05, 1.25, 1.10, "etcd 3.4\n3 nodes\n:2379"),
        (6.25, 2.75, 1.25, 1.10, "Redis 7\n:6379"),
        (7.60, 2.75, 1.25, 1.10, "RabbitMQ\n3.12\n:5672"),
        (8.95, 2.75, 1.25, 1.10, "MQTT\nMosquitto\n2.0  :1883"),
        (6.25, 1.30, 3.95, 1.20, "RocketMQ 5.5    name server :9876"),
    ]
    for x, y, w, h, text in systems:
        box(ax, x, y, w, h, text, SYSTEM, size=7.3)

    arrow(ax, 4.57, 4.55, 6.05, 4.55)
    arrow(ax, 6.05, 4.15, 4.57, 4.15)
    ax.text(5.31, 4.72, "publish", ha="center", fontsize=7.5, color="#243044")
    ax.text(5.31, 3.92, "consume", ha="center", fontsize=7.5, color="#243044")
    arrow(ax, 1.38, 3.85, 1.38, 3.30)
    arrow(ax, 3.42, 3.85, 3.42, 3.30)
    ax.text(5.31, 2.55, "jobs use Kafka\non the system host", ha="center", va="center",
            fontsize=7.5, color="#5c6770")

    ax.legend(handles=[
        Patch(facecolor=PROBE, edgecolor="#243044", label="probe"),
        Patch(facecolor=ENGINE, edgecolor="#243044", label="engine job on the probe host"),
        Patch(facecolor=SYSTEM, edgecolor="#243044", label="system under test"),
        Patch(facecolor=host_face, edgecolor="#243044", label="host"),
    ], loc="lower center", ncol=4, frameon=False, fontsize=8, bbox_to_anchor=(0.5, -0.01))

    fig.tight_layout()
    fig.savefig(OUT / "deployment.png", dpi=160)
    fig.savefig(OUT / "deployment.pdf")
    plt.close(fig)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    architecture()
    deployment()


if __name__ == "__main__":
    main()
