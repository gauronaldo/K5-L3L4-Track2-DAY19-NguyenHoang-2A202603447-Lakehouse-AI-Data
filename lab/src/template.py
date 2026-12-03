"""LAB 19 Starter Template — Day 19: Lakehouse & AI Data Management (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones + Stretch v2->v3:
- Milestone 1 (Core — Primary Grading Proof): build_run_manifest, run_time_travel_proof
- Milestone 2 (Core): run_direct_vs_catalog_drill
- Milestone 3 (Core — Primary Grading Proof): run_delete_but_still_there_drill
- Milestone 4 (Core — Primary Grading Proof): reembed_incremental, run_hash_keyed_reembed_drill
- Milestone 5 (Core): run_partition_pruning_drill
- Stretch S1 (Integrated Drill): run_v2_to_v3_upgrade_drill

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from lakehouse_engine import (
    DeterministicMrlEmbedder,
    DirectPathTableReader,
    LocalIcebergCatalog,
    compute_chunk_hash,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"
TABLE_NAME = "logix.policy_chunks"


def _resolve_base_dir(warehouse_dir: Optional[Path], prefix: str) -> Path:
    """Use the given warehouse directory, or a fresh temp directory when None."""
    if warehouse_dir is None:
        return Path(tempfile.mkdtemp(prefix=prefix))
    base_dir = Path(warehouse_dir)
    base_dir.mkdir(parents=True, exist_ok=True)
    return base_dir


def _load_chunks(file_name: str) -> List[Dict[str, Any]]:
    """Load a raw-data corpus file and attach the content hash of every chunk."""
    rows = json.loads((RAW_DATA_DIR / file_name).read_text(encoding="utf-8"))
    for row in rows:
        row["chunk_hash"] = compute_chunk_hash(row["text"])
    return rows


def _text_of(rows: List[Dict[str, Any]], chunk_id: str) -> str:
    return next((str(r["text"]) for r in rows if r.get("chunk_id") == chunk_id), "")


# =============================================================================
# MILESTONE 1 (Core · 25m — Primary Grading Proof): Time-Travel Proof & Run Manifest
# =============================================================================
def build_run_manifest(
    run_id: str,
    table_name: str,
    snapshot_id: int,
    model_id: str = "Qwen3-Embedding-0.6B-LocalZeroKey",
    dimension: int = 64,
    prompt_version: str = "ops-assistant-v2.3",
    index_version: str = "cosine-mrl64-v1",
) -> Dict[str, Any]:
    """TODO 1: Construct the reproducibility contract JSON object pinning
    snapshot_id alongside model_id, dimension, prompt_version, and index_version.
    """
    return {
        "run_id": str(run_id),
        "table": str(table_name),
        "snapshot_id": int(snapshot_id),
        "model_id": str(model_id),
        "dimension": int(dimension),
        "prompt_version": str(prompt_version),
        "index_version": str(index_version),
    }


def run_time_travel_proof(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 2: Reconstruct the exact historical index input of an older agent answer
    using `run_manifest.json` after the policy corpus has been updated to v2.

    Steps:
        1. Create LocalIcebergCatalog(base_dir) and table 'logix.policy_chunks'.
        2. Load `raw-data/logix_corpus_v1.json` (attach chunk_hash to each chunk) and append -> snap_v1.
        3. Build & write `run_manifest.json` inside `base_dir` pinning `snap_v1`.
        4. Load `raw-data/logix_corpus_v2_update.json` (POL-COD-01 updated 1.5% -> 2.0%),
           commit via `table.replace_rows_by_key(...)` -> snap_v2.
        5. Reload `run_manifest.json` from disk and Time-Travel read `table.read_rows(snapshot_id=manifest['snapshot_id'])`.
        6. Also read latest rows `table.read_rows()` and confirm `table.current_snapshot_id == snap_v2`
           (proving Time Travel read does NOT rollback the table!).

    Expected return keys:
        - manifest_path: str
        - snap_v1: int
        - snap_v2: int
        - current_snapshot_after_time_travel: int
        - historical_cod_text: str   (text of CHUNK-COD-01A at snap_v1 — must contain '1.5%')
        - latest_cod_text: str       (text of CHUNK-COD-01A at snap_v2 — must contain '2.0%')
        - historical_chunk_hashes: List[str]
        - read_did_not_rollback: bool
    """
    base_dir = _resolve_base_dir(warehouse_dir, "lab19_m1_")
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table(TABLE_NAME, format_version=2)

    # v1: the corpus the agent answered from yesterday
    v1_rows = _load_chunks("logix_corpus_v1.json")
    snap_v1, _ = table.append_rows(v1_rows)

    # Pin the snapshot together with model/prompt/index config and persist it to disk
    manifest = build_run_manifest("run-20261202-1610-001", TABLE_NAME, snap_v1)
    manifest_path = base_dir / "run_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")

    # v2: POL-COD-01 is updated (1.5% -> 2.0%), committed as a new snapshot
    v2_rows = _load_chunks("logix_corpus_v2_update.json")
    snap_v2 = table.replace_rows_by_key(v2_rows, key_field="chunk_id")

    # Time travel: read the manifest back from disk (not the in-memory dict) and use its snapshot
    loaded_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    historical_rows = table.read_rows(snapshot_id=int(loaded_manifest["snapshot_id"]))
    latest_rows = table.read_rows()
    current_after = table.current_snapshot_id

    return {
        "manifest_path": str(manifest_path),
        "snap_v1": int(snap_v1),
        "snap_v2": int(snap_v2),
        "current_snapshot_after_time_travel": int(current_after) if current_after is not None else -1,
        "historical_cod_text": _text_of(historical_rows, "CHUNK-COD-01A"),
        "latest_cod_text": _text_of(latest_rows, "CHUNK-COD-01A"),
        "historical_chunk_hashes": [str(r["chunk_hash"]) for r in historical_rows],
        "read_did_not_rollback": current_after == snap_v2,
    }


# =============================================================================
# MILESTONE 2 (Core · 15m): Direct Path (Read-Only) vs. Catalog Read/Write
# =============================================================================
def run_direct_vs_catalog_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 3: Contrast reading directly by file path (read-only) vs. reading & writing
    atomically through LocalIcebergCatalog.

    Expected return keys:
        - direct_read_count: int
        - direct_write_blocked: bool
        - catalog_count_after_write: int
        - catalog_snapshot_advanced: bool
    """
    base_dir = _resolve_base_dir(warehouse_dir, "lab19_m2_")
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table(TABLE_NAME, format_version=2)
    snap_before, _ = table.append_rows(_load_chunks("logix_corpus_v1.json"))

    # Direct path: points at one metadata file, can read but has no commit pointer to swap
    direct_reader = DirectPathTableReader(table.metadata_path)
    direct_rows = direct_reader.read_rows()
    try:
        direct_reader.write_rows([{"chunk_id": "CHUNK-DIRECT-X", "text": "should not be written"}])
        direct_write_blocked = False
    except PermissionError:
        direct_write_blocked = True

    # Catalog: load the table through the control plane and commit a new snapshot atomically
    cat_table = catalog.load_table(TABLE_NAME)
    extra_chunk = {
        "doc_id": "POL-OPS-05",
        "doc_version": 1,
        "team": "dispatch",
        "depot_id": "HN-CG",
        "region": "HN-NORTH",
        "chunk_id": "CHUNK-OPS-05A",
        "text": "Bo sung qua catalog: ca dem buu cuc HN-CG ban giao don truoc 22h.",
    }
    extra_chunk["chunk_hash"] = compute_chunk_hash(extra_chunk["text"])
    snap_after, _ = cat_table.append_rows([extra_chunk])
    after_rows = cat_table.read_rows()

    return {
        "direct_read_count": len(direct_rows),
        "direct_write_blocked": direct_write_blocked,
        "catalog_count_after_write": len(after_rows),
        "catalog_snapshot_advanced": snap_after > snap_before and cat_table.current_snapshot_id == snap_after,
    }


# =============================================================================
# MILESTONE 3 (Core · 20m — Primary Grading Proof): Delete-But-Still-There
# =============================================================================
def run_delete_but_still_there_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 4: Prove that logical DELETE only hides a recalled chunk from the latest snapshot
    while keeping it readable in prior snapshots and physically on disk until BOTH
    `expire_snapshots(keep_last=1)` AND `remove_orphan_files()` run.

    Steps:
        1. Create table 'logix.policy_chunks', append `logix_corpus_v1.json`.
        2. Append `logix_recalled_chunk.json` (`CHUNK-RECALL-01`) in its own commit -> `(snap_before_delete, recall_file)`.
        3. Call `table.logical_delete(['CHUNK-RECALL-01'])` -> `snap_after_delete`.
        4. Verify:
           - `present_in_latest` is False
           - `present_in_prior_snapshot` is True (via Time Travel on `snap_before_delete`)
           - `physical_file_exists_after_delete` is True (`recall_file.exists()`)
        5. Call `table.expire_snapshots(keep_last=1)` -> check reading `snap_before_delete` raises KeyError
           (`prior_snapshot_readable_after_expire == False`), and verify `recall_file.exists()` is STILL True!
        6. Call `table.remove_orphan_files()` -> verify `physical_file_exists_after_orphan_cleanup == False`.
    """
    recalled_id = "CHUNK-RECALL-01"
    base_dir = _resolve_base_dir(warehouse_dir, "lab19_m3_")
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table(TABLE_NAME, format_version=2)
    table.append_rows(_load_chunks("logix_corpus_v1.json"))

    # The recalled chunk gets its own commit, so it lives alone in one physical data file
    snap_before_delete, recall_file = table.append_rows(_load_chunks("logix_recalled_chunk.json"))

    def contains_recalled(rows: List[Dict[str, Any]]) -> bool:
        return any(r.get("chunk_id") == recalled_id for r in rows)

    # Phase 1 - logical delete: hidden from latest, still visible via time travel and on disk
    table.logical_delete([recalled_id])
    present_in_latest = contains_recalled(table.read_rows())
    present_in_prior_snapshot = contains_recalled(table.read_rows(snapshot_id=snap_before_delete))
    exists_after_delete = recall_file.exists()

    # Phase 2 - expire snapshots: old snapshot leaves metadata, the file is still on disk
    table.expire_snapshots(keep_last=1)
    try:
        table.read_rows(snapshot_id=snap_before_delete)
        prior_readable_after_expire = True
    except KeyError:
        prior_readable_after_expire = False
    exists_after_expire = recall_file.exists()

    # Phase 3 - orphan cleanup: files no live snapshot references are physically removed
    removed_orphans = table.remove_orphan_files()
    exists_after_cleanup = recall_file.exists()

    return {
        "present_in_latest": present_in_latest,
        "present_in_prior_snapshot": present_in_prior_snapshot,
        "physical_file_exists_after_delete": exists_after_delete,
        "prior_snapshot_readable_after_expire": prior_readable_after_expire,
        "physical_file_exists_after_expire_before_orphan": exists_after_expire,
        "physical_file_exists_after_orphan_cleanup": exists_after_cleanup,
        "removed_orphan_files": list(removed_orphans),
    }


# =============================================================================
# MILESTONE 4 (Core · 25m — Primary Grading Proof): Hash-Keyed Incremental Re-Embed
# =============================================================================
def reembed_incremental(
    chunks: List[Dict[str, Any]],
    existing_embeddings: List[Dict[str, Any]],
    embedder: DeterministicMrlEmbedder,
    model_id: str,
    dimension: int,
) -> List[Dict[str, Any]]:
    """TODO 5: Incrementally embed ONLY chunks whose composite key
    `(chunk_hash, model_id, dimension)` does not yet exist in `existing_embeddings`.

    CRITICAL: Preserve ALL prior rows in `existing_embeddings` so old and new vectors
    coexist on separate rows during model/dimension cutover!
    """
    dim = int(dimension)
    seen_keys = {
        (str(row["chunk_hash"]), str(row["model_id"]), int(row["dimension"]))
        for row in existing_embeddings
    }
    # Keep every prior row: old model/dimension vectors stay queryable during cutover
    output: List[Dict[str, Any]] = list(existing_embeddings)

    for chunk in chunks:
        c_hash = str(chunk.get("chunk_hash") or compute_chunk_hash(chunk["text"]))
        key = (c_hash, str(model_id), dim)
        if key in seen_keys:
            continue  # same content + same model + same dimension -> reuse, no embed call
        vector = embedder.embed(chunk["text"], dimension=dim)
        output.append(
            {
                "chunk_id": chunk.get("chunk_id"),
                "doc_id": chunk.get("doc_id"),
                "chunk_hash": c_hash,
                "model_id": str(model_id),
                "dimension": dim,
                "vector": vector,
            }
        )
        seen_keys.add(key)
    return output


def run_hash_keyed_reembed_drill() -> Dict[str, Any]:
    """Run incremental re-embedding on v1 (8 chunks) -> v2 (2 changed chunks) -> MRL dim cutover (64 -> 128).

    Expected return keys:
        - initial_embed_calls: int          (should be 8)
        - incremental_embed_calls: int      (should be 2 — ONLY changed chunks!)
        - cutover_dim128_calls: int         (should be 8)
        - total_embedding_rows: int         (8 initial + 2 changed at dim64 + 8 at dim128 = 18)
        - has_both_dim64_and_dim128: bool   (True — vector coexistence!)
    """
    embedder = DeterministicMrlEmbedder()
    v1_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    v2_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v2_update.json").read_text(encoding="utf-8"))
    for c in v1_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])
    for c in v2_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])

    embedder.reset_counter()
    embs_v1 = reembed_incremental(v1_chunks, [], embedder, embedder.model_id, dimension=64)
    initial_calls = embedder.call_count

    embedder.reset_counter()
    embs_v2 = reembed_incremental(v2_chunks, embs_v1, embedder, embedder.model_id, dimension=64)
    incremental_calls = embedder.call_count

    embedder.reset_counter()
    embs_cutover = reembed_incremental(v2_chunks, embs_v2, embedder, embedder.model_id, dimension=128)
    cutover_calls = embedder.call_count

    dims_present = {int(r["dimension"]) for r in embs_cutover}
    return {
        "initial_embed_calls": initial_calls,
        "incremental_embed_calls": incremental_calls,
        "cutover_dim128_calls": cutover_calls,
        "total_embedding_rows": len(embs_cutover),
        "has_both_dim64_and_dim128": (64 in dims_present and 128 in dims_present),
    }


# =============================================================================
# MILESTONE 5 (Core · 10m): Partition Pruning (bucket + truncate)
# =============================================================================
def run_partition_pruning_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 6: Create a partitioned table with `bucket(4, depot_id)` and `truncate(2, region)`,
    append each document's chunks into separate data files by depot/region, and verify
    `explain_pruning(region_prefix='HN', depot_id='HN-CG')` skips non-matching files (`files_pruned >= 2`).
    """
    base_dir = _resolve_base_dir(warehouse_dir, "lab19_m5_")
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table(
        "logix.policy_chunks_partitioned",
        format_version=2,
        partition_spec={"depot_buckets": 4, "region_truncate": 2},
    )

    # One append per depot -> one data file per partition, each with its own partition summary
    rows_by_depot: Dict[str, List[Dict[str, Any]]] = {}
    for row in _load_chunks("logix_corpus_v1.json"):
        rows_by_depot.setdefault(str(row["depot_id"]), []).append(row)
    for depot_id in sorted(rows_by_depot):
        table.append_rows(rows_by_depot[depot_id])

    plan = table.explain_pruning(region_prefix="HN", depot_id="HN-CG")
    return {
        "total_files": int(plan["total_files"]),
        "files_scanned": int(plan["files_scanned"]),
        "files_pruned": int(plan["files_pruned"]),
        "matched_chunk_ids": sorted(str(r["chunk_id"]) for r in plan["matched_rows"]),
    }


# =============================================================================
# STRETCH S1 (Bonus / Integrated): Iceberg v2 -> v3 Upgrade Drill (Puffin DV + _row_id)
# =============================================================================
def run_v2_to_v3_upgrade_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 7: Start with a format-version=2 table, commit snap_v2, upgrade to format-version=3,
    perform a logical delete (writing a JSON sidecar simulating a deletion vector) creating snap_v3,
    and verify Time Travel works across BOTH v2 and v3 snapshots.
    """
    base_dir = _resolve_base_dir(warehouse_dir, "lab19_s1_")
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_v2_to_v3", format_version=2)
    snap_v2, _ = table.append_rows(_load_chunks("logix_corpus_v1.json"))

    # Upgrade metadata in place; existing v2 snapshots stay readable
    table.upgrade_to_v3()
    format_version = table.format_version

    # On v3 the engine writes a JSON sidecar (simulated deletion vector) keyed by _row_id
    snap_v3 = table.logical_delete(["CHUNK-SLA-04B"])

    v2_rows = table.read_rows(snapshot_id=snap_v2)
    v3_rows = table.read_rows(snapshot_id=snap_v3)
    puffin_dir = table.table_dir / "puffin"
    dv_files = sorted(puffin_dir.glob("dv-*.json")) if puffin_dir.exists() else []

    return {
        "format_version_after_upgrade": int(format_version),
        "v2_snapshot_count": len(v2_rows),
        "v3_snapshot_count": len(v3_rows),
        "puffin_dv_created": len(dv_files) > 0,
        "row_ids_present": bool(v3_rows) and all("_row_id" in r for r in v3_rows),
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 19 Smoke Run ===")
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        m1 = run_time_travel_proof(base / "m1")
        print(f"[M1 Time Travel]        read_did_not_rollback={m1['read_did_not_rollback']}")
        m2 = run_direct_vs_catalog_drill(base / "m2")
        print(f"[M2 Direct vs Catalog]  direct_write_blocked={m2['direct_write_blocked']}")
        m3 = run_delete_but_still_there_drill(base / "m3")
        print(
            f"[M3 Delete-Still-There] exists_after_delete={m3['physical_file_exists_after_delete']} "
            f"| exists_after_purge={m3['physical_file_exists_after_orphan_cleanup']}"
        )
        m4 = run_hash_keyed_reembed_drill()
        print(
            f"[M4 Hash Re-Embed]      initial={m4['initial_embed_calls']} "
            f"| incremental={m4['incremental_embed_calls']}"
        )
        m5 = run_partition_pruning_drill(base / "m5")
        print(f"[M5 Partition Pruning]  files_pruned={m5['files_pruned']}")
        s1 = run_v2_to_v3_upgrade_drill(base / "s1")
        print(f"[S1 Iceberg v2 -> v3]   format_version={s1['format_version_after_upgrade']}")
    print("All drills ran cleanly (M1-M5 + S1).")


if __name__ == "__main__":
    main()
