"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:

    SHIPMENT_STATUS_DICT = [
        ("IN_TRANSIT", 1764661000000),
        ("DELIVERY_FAILED", 1764662000000),
        ("COD_COLLECTED", 1764663000000),
    ]

    path = Path(seed_path or RAW_DATA_DIR / "logix_shipments_seed.json")
    db = SourceDatabase()

    db.create_replication_slot("logix_m1_slot", start_lsn=0)

    for row in json.loads(path.read_text(encoding="utf-8")):
        db.insert_shipment(row)

    for status, timestamp in SHIPMENT_STATUS_DICT:
        db.update_shipment_status(hop_shipment_id, status, timestamp)

    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    batch = db.extract_nightly_batch(0)
    batch_ids = [r["shipment_id"] for r in batch]
    cdc = db.read_cdc_events(
        "logix_m1_slot", include_tombstones=True, advance_slot=True
    )

    return {
        "batch_shipment_ids": batch_ids,
        "batch_saw_delete": delete_shipment_id in batch_ids,
        "batch_saw_intermediate_failed": any(
            r["shipment_id"] == hop_shipment_id and r["status"] == "DELIVERY_FAILED"
            for r in batch
        ),
        "cdc_delete_events": [
            e
            for e in cdc
            if e["key"] == delete_shipment_id and e["value"] and e["value"]["op"] == "d"
        ],
        "tombstone_events": [
            e for e in cdc if e["key"] == delete_shipment_id and e["value"] is None
        ],
        "cdc_hop_statuses": [
            e["value"]["after"]["status"]
            for e in cdc
            if e["key"] == hop_shipment_id and e["value"] and e["value"]["after"]
        ],
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    with db.transaction():
        db.insert_shipment(order)

        if fail_after_order:
            raise RuntimeError("Simulated mid-tx failure")

        event = {
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": order,
        }

        db.insert_outbox_event(event)

    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:

    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"

    key = str(outbox_record["aggregateid"])

    value = json.loads(outbox_record["payload"])
    return broker.produce(
        topic,
        key=key,
        value=value,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    messages = broker.poll_ordered_by_lsn(topic, group_id=group_id)

    processed = 0
    max_offset_by_partition = {}

    for msg in messages:
        max_offset_by_partition[msg.partition] = max(
            max_offset_by_partition.get(msg.partition, -1), msg.offset
        )

        if msg.value is not None:
            op = msg.value["op"]
            lsn = int(msg.value["lsn"])
            if op in ("c", "u", "r"):
                after = msg.value["after"]
                fn = (
                    sink.upsert_shipment
                    if sink.mode == "merge"
                    else sink.append_shipment
                )
                fn(
                    after["shipment_id"],
                    after["depot_id"],
                    after["cod_amount_vnd"],
                    after["status"],
                    lsn,
                )
            elif op == "d" and sink.mode == "merge":
                sid = (msg.value.get("before") or {}).get("shipment_id", msg.key)
                sink.delete_shipment(sid, lsn)

        processed += 1
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(f"Simulated crash after {processed} messages")

    for part, off in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, part, off + 1)

    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    path = Path(events_path or RAW_DATA_DIR / "logix_cod_events.jsonl")
    raw_events = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    topic = "logix.public.code_shipments"

    def _run(mode: str, crash_n: Optional[int]) -> CodSinkTable:
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for ev in raw_events:
            broker.produce(topic, key=ev["key"], value=ev["value"])
        sink = CodSinkTable(mode=mode)
        try:
            consume_batch_with_sink(
                broker, topic, f"grp-{mode}", sink, crash_after_n=crash_n
            )
        except SimulatedCrashError:
            consume_batch_with_sink(
                broker, topic, f"grp-{mode}", sink, crash_after_n=None
            )
        return sink

    g = _run("merge", None)
    m = _run("merge", crash_after_n)
    ab = _run("append", None)
    ap = _run("append", crash_after_n)

    g_sha, m_sha, ap_sha = (
        g.sha256_checksum(),
        m.sha256_checksum(),
        ap.sha256_checksum(),
    )
    return {
        "golden_count": g.row_count(),
        "golden_total_cod_vnd": g.total_cod_vnd(),
        "golden_sha256": g_sha,
        "merge_count": m.row_count(),
        "merge_total_cod_vnd": m.total_cod_vnd(),
        "merge_sha256": m_sha,
        "merge_matches_golden": (
            m.row_count() == g.row_count()
            and m.total_cod_vnd() == g.total_cod_vnd()
            and m_sha == g_sha
        ),
        "append_count": ap.row_count(),
        "append_total_cod_vnd": ap.total_cod_vnd(),
        "append_sha256": ap_sha,
        "append_corrupted": (
            ap.row_count() != g.row_count()
            or ap.total_cod_vnd() != g.total_cod_vnd()
            or ap_sha != g_sha
        ),
        "append_baseline_count": ab.row_count(),
        "append_baseline_total_cod_vnd": ab.total_cod_vnd(),
        "append_baseline_sha256": ab.sha256_checksum(),
        "replay_extra_rows": ap.row_count() - ab.row_count(),
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    db = SourceDatabase()
    slot_name = "logix_cod_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    db.pause_connector(slot_name)
    db.write_noise_events(count=noise_writes, bytes_each=4096)

    lag_while_paused_bytes = db.get_slot_lag_bytes(slot_name)
    alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes

    db.resume_connector(slot_name)
    db.emit_heartbeat(slot_name)
    lag_after_heartbeat_bytes = db.get_slot_lag_bytes(slot_name)

    db.drop_replication_slot(slot_name)
    db.reclaim_wal()
    retained_wal_after_drop_bytes = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused_bytes,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat_bytes,
        "retained_wal_after_drop_bytes": retained_wal_after_drop_bytes,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    prev_schema = registry.get_latest_schema(subject)
    if prev_schema is None:
        ver = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": ver,
            "breaking_fields": [],
            "reasons": [],
        }

    prev_fields = {f["name"]: f for f in prev_schema.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        if name not in prev_fields:
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(
                    f"New required field '{name}' has no default value (breaks BACKWARD compatibility)"
                )
        else:
            old_type = prev_fields[name].get("type")
            new_type = field.get("type")
            if new_type != old_type:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' changed type from '{old_type}' to '{new_type}' (breaks BACKWARD compatibility)"
                )

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    ver = registry.register_raw(subject, candidate_schema)
    return {
        "compatible": True,
        "registered_version": ver,
        "breaking_fields": [],
        "reasons": [],
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(
        f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}"
    )

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {
            "shipment_id": "LX-SMOKE-1",
            "depot_id": "HN-CG",
            "cod_amount_vnd": 100000,
            "status": "CREATED",
        },
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(
            reg, schemas["subject"], schemas["v1_baseline"]
        )
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
