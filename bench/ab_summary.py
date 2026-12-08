"""Summarizes ab_client_open.sh's output (stdin): per arm the median of the per-run means, and the arms' ratios."""
import json
import statistics
import sys

arms: dict[str, list[dict]] = {}
for line in sys.stdin:
    name, _, body = line.partition(" ")
    if body.startswith("{"):
        arms.setdefault(name, []).append(json.loads(body))
for key in ("cpu_ns_per_open", "wall_ns_per_open"):
    med = {a: statistics.median(r[key] for r in runs) for a, runs in arms.items()}
    for a, runs in sorted(arms.items()):
        values = [r[key] for r in runs]
        print(f"{key} {a}: median {med[a]:.0f} min {min(values):.0f} max {max(values):.0f} n={len(values)}")
    print(f"{key} A/A base2/base {med['base2'] / med['base']:.3f}  A/B fix/base {med['fix'] / med['base']:.3f}")
