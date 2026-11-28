"""Turn results/*.jsonl into a markdown table, one row per pair, grouped."""
import json
import pathlib
import statistics
import sys

GROUPS = {"ml": "ML version bumps", "data": "Spark / Flink", "svc": "CI-rebuilt microservices"}
d = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "results")


def gb(n):
    return f"{n / 1e9:.2f}" if n >= 1e9 else f"{n / 1e9:.3f}"


for g, title in GROUPS.items():
    f = d / f"{g}.jsonl"
    if not f.exists():
        continue
    rows = [json.loads(x) for x in f.read_text().splitlines() if x.strip()]
    print(f"\n### {title}\n")
    print("| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | B's new layers disk, CAS ÷ today | Pair node disk, CAS ÷ today |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        shared = 100 * r["chainid_shared_compressed_bytes"] / max(r["b_compressed_bytes"], 1)
        print(f"| `{r['image_a']}` → `{r['image_b'].split(':')[-1]}` | {gb(r['b_compressed_bytes'])} | "
              f"{r['chainid_shared_layers']}/{r['b_layers']} layers, {shared:.0f}% | {gb(r['rest_compressed_bytes'])} | "
              f"**{r['overlap_pct_of_rest_tar']:.1f}%** | {r['disk_cas_over_today']:.2f}× | {r['node_disk_cas_over_today']:.2f}× |")
    ov = [r["overlap_pct_of_rest_tar"] for r in rows if r["rest_tar_bytes"] > 0]
    if ov:
        print(f"\nOverlap beyond chainID: min {min(ov):.1f}%, median {statistics.median(ov):.1f}%, max {max(ov):.1f}% over {len(ov)} pairs.")
