# Baseline verification subset

Two archived cells were run once with `examples/run_policy_ablation.py`. The archived `measurements/policy_ablation.json` was not modified.

| Cell | Fresh staleness p95 | Archived rep 1 | Fresh frame discards | Archived | Chain |
| --- | --- | --- | --- | --- | --- |
| mitdb drop_oldest 8.0 Mbit/s 20.0 ms | 5.0 | 22.0 | 404 | 767 | closed |
| mitdb block 8.0 Mbit/s 20.0 ms | 711.05 | 1374.75 | 384 | 748 | closed |
