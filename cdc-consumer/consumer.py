import json
import os
import struct
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import psycopg2
import requests
from psycopg2.extras import LogicalReplicationConnection
from redis import Redis

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.getenv("POSTGRES_USER", "cdc_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "cdc_password")
POSTGRES_DB = os.getenv("POSTGRES_DB", "catalog")
PGSLOT = os.getenv("PGSLOT", "my_replication_slot")
PGPUBLICATION = os.getenv("PGPUBLICATION", "my_publication")
MEILI_HOST = os.getenv("MEILI_HOST", "http://meilisearch:7700").rstrip("/")
MEILI_MASTER_KEY = os.getenv("MEILI_MASTER_KEY", "masterKey123")
MEILI_INDEX = os.getenv("MEILI_INDEX", "products")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
LSN_CHECKPOINT_FILE = Path(os.getenv("LSN_CHECKPOINT_FILE", "/app/state/lsn_checkpoint.txt"))
HEARTBEAT_FILE = Path("/app/state/consumer_heartbeat.txt")

MEILI_HEADERS = {
    "Authorization": f"Bearer {MEILI_MASTER_KEY}",
    "Content-Type": "application/json",
}


class PgOutputParser:
    def __init__(self) -> None:
        self.relations: Dict[int, Dict] = {}

    @staticmethod
    def _read_cstring(buf: bytes, offset: int) -> Tuple[str, int]:
        end = buf.index(b"\x00", offset)
        return buf[offset:end].decode("utf-8"), end + 1

    @staticmethod
    def _read_int16(buf: bytes, offset: int) -> Tuple[int, int]:
        return struct.unpack_from("!h", buf, offset)[0], offset + 2

    @staticmethod
    def _read_int32(buf: bytes, offset: int) -> Tuple[int, int]:
        return struct.unpack_from("!i", buf, offset)[0], offset + 4

    @staticmethod
    def _read_int64(buf: bytes, offset: int) -> Tuple[int, int]:
        return struct.unpack_from("!q", buf, offset)[0], offset + 8

    def _read_tuple_data(self, buf: bytes, offset: int, relation_id: int) -> Tuple[Dict, int]:
        ncols, offset = self._read_int16(buf, offset)
        relation = self.relations[relation_id]
        row: Dict[str, Optional[str]] = {}

        for idx in range(ncols):
            kind = chr(buf[offset])
            offset += 1
            col_name = relation["columns"][idx]["name"]
            if kind == "n":
                row[col_name] = None
            elif kind == "u":
                row[col_name] = None
            elif kind == "t":
                ln, offset = self._read_int32(buf, offset)
                value = buf[offset : offset + ln].decode("utf-8")
                offset += ln
                row[col_name] = value
            else:
                raise ValueError(f"Unsupported tuple value kind: {kind}")

        return row, offset

    def parse(self, payload: bytes) -> Dict:
        tag = chr(payload[0])
        offset = 1

        if tag == "B":
            final_lsn, offset = self._read_int64(payload, offset)
            _commit_time, offset = self._read_int64(payload, offset)
            xid, offset = self._read_int32(payload, offset)
            return {"type": "BEGIN", "xid": xid, "final_lsn": final_lsn}

        if tag == "C":
            _flags = payload[offset]
            offset += 1
            commit_lsn, offset = self._read_int64(payload, offset)
            end_lsn, offset = self._read_int64(payload, offset)
            _commit_time, offset = self._read_int64(payload, offset)
            return {"type": "COMMIT", "commit_lsn": commit_lsn, "end_lsn": end_lsn}

        if tag == "R":
            relation_id, offset = self._read_int32(payload, offset)
            namespace, offset = self._read_cstring(payload, offset)
            relname, offset = self._read_cstring(payload, offset)
            replica_identity = chr(payload[offset])
            offset += 1
            ncols, offset = self._read_int16(payload, offset)

            columns = []
            for _ in range(ncols):
                _flags = payload[offset]
                offset += 1
                col_name, offset = self._read_cstring(payload, offset)
                _typid, offset = self._read_int32(payload, offset)
                _typmod, offset = self._read_int32(payload, offset)
                columns.append({"name": col_name})

            self.relations[relation_id] = {
                "namespace": namespace,
                "name": relname,
                "replica_identity": replica_identity,
                "columns": columns,
            }
            return {"type": "RELATION", "relation_id": relation_id}

        if tag == "I":
            relation_id, offset = self._read_int32(payload, offset)
            tuple_tag = chr(payload[offset])
            offset += 1
            if tuple_tag != "N":
                raise ValueError("Insert missing NEW tuple")
            row, offset = self._read_tuple_data(payload, offset, relation_id)
            return {"type": "INSERT", "relation_id": relation_id, "new": row}

        if tag == "U":
            relation_id, offset = self._read_int32(payload, offset)
            old_row = None
            marker = chr(payload[offset])
            if marker in ("K", "O"):
                offset += 1
                old_row, offset = self._read_tuple_data(payload, offset, relation_id)
                marker = chr(payload[offset])
            if marker != "N":
                raise ValueError("Update missing NEW tuple")
            offset += 1
            new_row, offset = self._read_tuple_data(payload, offset, relation_id)
            return {
                "type": "UPDATE",
                "relation_id": relation_id,
                "old": old_row,
                "new": new_row,
            }

        if tag == "D":
            relation_id, offset = self._read_int32(payload, offset)
            marker = chr(payload[offset])
            if marker not in ("K", "O"):
                raise ValueError("Delete missing OLD tuple")
            offset += 1
            old_row, offset = self._read_tuple_data(payload, offset, relation_id)
            return {"type": "DELETE", "relation_id": relation_id, "old": old_row}

        return {"type": "OTHER", "tag": tag}


class CDCConsumer:
    def __init__(self) -> None:
        self.parser = PgOutputParser()
        self.redis = Redis.from_url(REDIS_URL, decode_responses=True)
        self.pending_ops: List[Tuple[str, Dict]] = []
        self.last_processed_lsn = self._load_checkpoint()

    def _db_dsn(self, replication: bool = False) -> str:
        dsn = (
            f"host={POSTGRES_HOST} port={POSTGRES_PORT} dbname={POSTGRES_DB} "
            f"user={POSTGRES_USER} password={POSTGRES_PASSWORD}"
        )
        if replication:
            dsn += " replication=database"
        return dsn

    def _touch_heartbeat(self) -> None:
        HEARTBEAT_FILE.parent.mkdir(parents=True, exist_ok=True)
        HEARTBEAT_FILE.write_text(datetime.now(timezone.utc).isoformat(), encoding="utf-8")

    @staticmethod
    def _int_to_lsn(value: int) -> str:
        return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"

    @staticmethod
    def _lsn_to_int(value: str) -> int:
        left, right = value.strip().split("/")
        return (int(left, 16) << 32) + int(right, 16)

    def _load_checkpoint(self) -> Optional[int]:
        if not LSN_CHECKPOINT_FILE.exists():
            return None
        raw = LSN_CHECKPOINT_FILE.read_text(encoding="utf-8").strip()
        return self._lsn_to_int(raw) if raw else None

    def _save_checkpoint(self, lsn: int) -> None:
        LSN_CHECKPOINT_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = LSN_CHECKPOINT_FILE.with_suffix(".tmp")
        tmp.write_text(self._int_to_lsn(lsn), encoding="utf-8")
        tmp.replace(LSN_CHECKPOINT_FILE)

    def _ensure_slot_exists(self) -> None:
        with psycopg2.connect(self._db_dsn()) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s",
                    (PGSLOT,),
                )
                if cur.fetchone():
                    return
                cur.execute(
                    "SELECT * FROM pg_create_logical_replication_slot(%s, 'pgoutput')",
                    (PGSLOT,),
                )

    def _ensure_meili_index(self) -> None:
        requests.post(
            f"{MEILI_HOST}/indexes",
            headers=MEILI_HEADERS,
            data=json.dumps({"uid": MEILI_INDEX, "primaryKey": "id"}),
            timeout=10,
        )
        settings = {
            "searchableAttributes": ["name", "description", "category"],
            "filterableAttributes": ["category", "in_stock"],
            "sortableAttributes": ["price", "quantity"],
        }
        requests.patch(
            f"{MEILI_HOST}/indexes/{MEILI_INDEX}/settings",
            headers=MEILI_HEADERS,
            data=json.dumps(settings),
            timeout=10,
        )

    def _fetch_product_document(self, product_id: int) -> Optional[Dict]:
        with psycopg2.connect(self._db_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT p.product_id, p.name, p.description, p.price,
                           c.name AS category, COALESCE(i.quantity, 0) AS quantity
                    FROM products p
                    LEFT JOIN categories c ON c.category_id = p.category_id
                    LEFT JOIN inventory i ON i.product_id = p.product_id
                    WHERE p.product_id = %s
                    """,
                    (product_id,),
                )
                row = cur.fetchone()
                if not row:
                    return None
                return {
                    "id": row[0],
                    "name": row[1],
                    "description": row[2],
                    "price": float(row[3]),
                    "category": row[4],
                    "quantity": int(row[5]),
                    "in_stock": int(row[5]) > 0,
                }

    def _index_document(self, doc: Dict) -> None:
        requests.post(
            f"{MEILI_HOST}/indexes/{MEILI_INDEX}/documents",
            headers=MEILI_HEADERS,
            data=json.dumps([doc]),
            timeout=10,
        ).raise_for_status()

    def _delete_document(self, product_id: int) -> None:
        resp = requests.delete(
            f"{MEILI_HOST}/indexes/{MEILI_INDEX}/documents/{product_id}",
            headers={"Authorization": f"Bearer {MEILI_MASTER_KEY}"},
            timeout=10,
        )
        if resp.status_code not in (200, 202, 204, 404):
            resp.raise_for_status()

    def _publish_event(self, table: str, operation: str) -> None:
        payload = {
            "table": table,
            "operation": operation,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self.redis.publish("cdc_events", json.dumps(payload))

    def _apply_ops(self) -> None:
        for op, payload in self.pending_ops:
            if payload.get("table") != "products":
                continue

            if op in ("INSERT", "UPDATE"):
                product_id = int(payload["product_id"])
                doc = self._fetch_product_document(product_id)
                if doc:
                    self._index_document(doc)
            elif op == "DELETE":
                product_id = int(payload["product_id"])
                self._delete_document(product_id)

            self._publish_event(payload.get("table", "unknown"), op)

    def _row_to_product_event(self, relation_id: int, row: Optional[Dict]) -> Optional[Dict]:
        if row is None:
            return None
        relation = self.parser.relations.get(relation_id)
        if not relation:
            return None
        table = relation["name"]
        product_id = None
        if table == "products":
            product_id = row.get("product_id")
        elif table == "inventory":
            product_id = row.get("product_id")
        elif table == "categories":
            return {"table": table, "product_id": None}

        if product_id is None:
            return None
        return {"table": table, "product_id": product_id}

    def _handle_decoded_message(self, decoded: Dict) -> None:
        msg_type = decoded["type"]

        if msg_type == "INSERT":
            ev = self._row_to_product_event(decoded["relation_id"], decoded.get("new"))
            if ev and ev["table"] == "products":
                self.pending_ops.append(("INSERT", ev))

        elif msg_type == "UPDATE":
            ev = self._row_to_product_event(decoded["relation_id"], decoded.get("new") or decoded.get("old"))
            if ev and ev["table"] == "products":
                self.pending_ops.append(("UPDATE", ev))

        elif msg_type == "DELETE":
            ev = self._row_to_product_event(decoded["relation_id"], decoded.get("old"))
            if ev and ev["table"] == "products":
                self.pending_ops.append(("DELETE", ev))

    def start(self) -> None:
        self._ensure_slot_exists()
        self._ensure_meili_index()
        self._touch_heartbeat()

        conn = psycopg2.connect(self._db_dsn(replication=True), connection_factory=LogicalReplicationConnection)
        cur = conn.cursor()

        options = {"proto_version": "1", "publication_names": PGPUBLICATION}
        start_lsn = self.last_processed_lsn
        start_lsn_str = self._int_to_lsn(start_lsn) if start_lsn is not None else "0/0"

        def consume(msg) -> None:
            self._touch_heartbeat()
            decoded = self.parser.parse(msg.payload)

            if decoded["type"] == "COMMIT":
                self._apply_ops()
                self.pending_ops.clear()
                commit_lsn = msg.data_start
                if commit_lsn is None:
                    commit_lsn = decoded.get("commit_lsn") or decoded.get("end_lsn")
                if commit_lsn is not None:
                    self._save_checkpoint(commit_lsn)
                    msg.cursor.send_feedback(flush_lsn=commit_lsn)
            else:
                self._handle_decoded_message(decoded)

            feedback_lsn = msg.data_start
            if feedback_lsn is not None:
                msg.cursor.send_feedback(write_lsn=feedback_lsn, flush_lsn=feedback_lsn, reply=True)
            else:
                msg.cursor.send_feedback(reply=True)

        print(f"Starting replication from LSN: {start_lsn_str}", flush=True)
        cur.start_replication(slot_name=PGSLOT, options=options, start_lsn=start_lsn_str)
        cur.consume_stream(consume)


if __name__ == "__main__":
    while True:
        try:
            consumer = CDCConsumer()
            consumer.start()
        except Exception as exc:
            print(f"CDC consumer error: {exc}", flush=True)
            time.sleep(3)
