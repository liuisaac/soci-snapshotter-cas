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
    print("| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | Pair node disk, raw CAS ÷ today | Pair node disk, zstd CAS ÷ today |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        shared = 100 * r["chainid_shared_compressed_bytes"] / max(r["b_compressed_bytes"], 1)
        print(f"| `{r['image_a']}` → `{r['image_b'].split(':')[-1]}` | {gb(r['b_compressed_bytes'])} | "
              f"{r['chainid_shared_layers']}/{r['b_layers']} layers, {shared:.0f}% | {gb(r['rest_compressed_bytes'])} | "
              f"**{r['overlap_pct_of_rest_tar']:.1f}%** | {r['node_disk_cas_over_today']:.2f}× | **{r['node_disk_cas_zstd_over_today']:.2f}×** |")
    ov = [r["overlap_pct_of_rest_tar"] for r in rows if r["rest_tar_bytes"] > 0]
    if ov:
        print(f"\nOverlap beyond chainID: min {min(ov):.1f}%, median {statistics.median(ov):.1f}%, max {max(ov):.1f}% over {len(ov)} pairs.")
    zs = [r["node_disk_cas_zstd_over_today"] for r in rows if "node_disk_cas_zstd_over_today" in r]
    if zs:
        print(f"Pair node disk with zstd at rest: min {min(zs):.2f}×, median {statistics.median(zs):.2f}×, max {max(zs):.2f}× of today.")
    if rows and "fetch" in rows[0]:
        print(f"\nRegistry bytes (% of today) and range requests for B's new layers with A resident, if a fetch could start and stop every N bytes. "
              f"'carried' = tar headers shipped in the index; 'fetched' = headers come from the registry.\n")
        units = [f["unit_bytes"] for f in rows[0]["fetch"]]
        hdr = " | ".join(f"{u >> 10} KiB carried / fetched" for u in units)
        print(f"| B | Today reqs | {hdr} |")
        print("|---|---:|" + "---:|" * len(units))
        for r in rows:
            cells = " | ".join(
                f"{f['headers_carried_fetch_pct_of_today']:.0f}% ({f['headers_carried_range_requests']}) / {f['headers_fetched_fetch_pct_of_today']:.0f}% ({f['headers_fetched_range_requests']})"
                for f in r["fetch"])
            print(f"| `{r['image_b']}` | {r['today_range_requests']} | {cells} |")
        cpu = [(r["cpu_sha256_sec_per_gb"], r["cpu_zstd_encode_sec_per_gb"], r["cpu_zstd_decode_sec_per_gb"], r["zstd_ratio_all_chunks"]) for r in rows]
        med = lambda i: statistics.median(c[i] for c in cpu)
        print(f"\nCPU per GB of chunk data (median over pairs, this machine): sha256 {med(0):.2f}s, zstd encode {med(1):.2f}s, zstd decode {med(2):.2f}s; zstd ratio {med(3):.2f}×.")

lat = d / "latency.jsonl"
if lat.exists():
    print("\n### Range-request latency (sequential, median of 15)\n")
    print("| Image (largest layer) | 64 KiB | 256 KiB | 1 MiB | 4 MiB |")
    print("|---|---:|---:|---:|---:|")
    for line in lat.read_text().splitlines():
        if not line.strip():
            continue
        x = json.loads(line)
        cells = " | ".join(f"{r['median_ms']:.0f} ms ({r['mb_per_s']:.0f} MB/s)" for r in x["rows"])
        print(f"| `{x['image']}` | {cells} |")
