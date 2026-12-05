"""存储层：SQLite 管提交/检索元数据，Parquet 按街道存明细。

设计要点
--------
1. 每次成功提交为受影响街道各写一份**新版本不可变 Parquet**，
   并在 SQLite 事务里把 street_files 指针切到新文件；查询永远只跟
   SQLite 指针走，因此读到的总是同一份已提交数据，失败中的半成品不可见。
2. alarm_entries 留存所有收到的版本（迟到旧版也留档）；alarm_heads
   维护每个告警号的现行最高修订与现行归属（街道/UTC 日）。
3. 撤回也是一种版本（tombstone）；现行最高修订为撤回的告警不出数。
4. 同号同修订内容一致 -> 原样重传只计一次；内容冲突 -> 整批退回。
5. 查询先在同一读事务里选定「已提交版本」，并登记一次读租约（pin）；
   打开/读取 Parquet 期间，后续提交即使切换了指针也不影响已选版本。
   查询报错也释放租约；无人引用的旧文件在提交/查询结束时回收。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timezone
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

from . import config
from .validation import ACTION_UPSERT, ACTION_WITHDRAW, ValidationError, validate_record

SCHEMA = pa.schema(
    [
        pa.field("alarm_no", pa.string()),
        pa.field("revision", pa.int64()),
        pa.field("street", pa.string()),
        pa.field("event_time", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("sound_level", pa.float64()),
    ]
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS batches (
    batch_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    action          TEXT NOT NULL CHECK (action IN ('upsert', 'withdraw')),
    request_hash    TEXT NOT NULL,
    record_count    INTEGER NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    reason          TEXT,
    created_at      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS alarm_entries (
    alarm_no        TEXT NOT NULL,
    revision        INTEGER NOT NULL,
    action          TEXT NOT NULL CHECK (action IN ('upsert', 'withdraw')),
    street          TEXT,
    event_time      TEXT,
    sound_level     REAL,
    content_hash    TEXT NOT NULL,
    batch_id        INTEGER NOT NULL REFERENCES batches(batch_id),
    created_at      TEXT NOT NULL,
    PRIMARY KEY (alarm_no, revision)
);
CREATE TABLE IF NOT EXISTS alarm_heads (
    alarm_no        TEXT PRIMARY KEY,
    head_revision   INTEGER NOT NULL,
    current_action  TEXT NOT NULL,
    street          TEXT,
    event_time      TEXT,
    sound_level     REAL
);
CREATE TABLE IF NOT EXISTS street_files (
    street          TEXT PRIMARY KEY,
    parquet_path    TEXT NOT NULL,
    parquet_version INTEGER NOT NULL,
    updated_at      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS parquet_pins (
    pin_id          TEXT PRIMARY KEY,
    parquet_path    TEXT NOT NULL,
    created_at      TEXT NOT NULL
);
"""

_FILENAME_RE = re.compile(r"[^0-9A-Za-z_\-一-鿿]+")


class BatchRejected(Exception):
    """整批退回（校验失败 / 内容冲突 / 写入失败）。"""

    def __init__(self, reason: str, *, rejected: bool = True):
        super().__init__(reason)
        self.reason = reason
        # rejected=False 表示幂等命中，并非失败
        self.rejected = rejected


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_iso_ts(text: str) -> float:
    try:
        return datetime.fromisoformat(text).timestamp()
    except (ValueError, TypeError):
        return 0.0


def _content_hash(rec: dict) -> str:
    if rec["action"] == ACTION_UPSERT:
        payload = {
            "action": ACTION_UPSERT,
            "alarm_no": rec["alarm_no"],
            "revision": rec["revision"],
            "street": rec["street"],
            "event_time": rec["event_time"].isoformat(),
            "sound_level": rec["sound_level"],
        }
    else:
        payload = {
            "action": ACTION_WITHDRAW,
            "alarm_no": rec["alarm_no"],
            "revision": rec["revision"],
        }
    blob = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def _request_hash(action: str, records: list[dict]) -> str:
    payload = sorted(
        (
            {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in rec.items()}
            for rec in records
        ),
        key=lambda d: (d.get("alarm_no", ""), d.get("revision", 0)),
    )
    blob = json.dumps(
        {"action": action, "records": payload},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def _versioned_name(street: str, version: int) -> str:
    """街道 + 版本 -> 基础文件名（不含目录）。

    文件名带街道原文的短哈希：即使两个街道清洗后同名也不会生成同一路径。
    版本号对每个街道只增不减，旧版本文件被回收后其路径不会再被使用，
    因此正在被查询读取的旧路径不会被别的批次/别的街道覆盖。
    """
    base = _FILENAME_RE.sub("_", street).strip("_") or "street"
    digest = hashlib.sha256(street.encode("utf-8")).hexdigest()[:8]
    return f"{base}_{digest}__v{version}.parquet"


def _street_filename(street: str, version: int, parquet_dir: str) -> tuple[str, int]:
    """新版本文件名：版本号单调递增，绝不覆盖磁盘上仍存在的文件。

    正常情况下版本号 = 指针版本 + 1，不会与现存文件同名；若目录里残留
    同名旧文件（例如异常中断后的半成品），就顺延到下一个未占用的版本号
    （返回实际使用的版本号，指针按它登记）。
    """
    candidate_version = version
    while True:
        name = _versioned_name(street, candidate_version)
        if not os.path.exists(os.path.join(parquet_dir, name)):
            return name, candidate_version
        candidate_version += 1


class NoiseStore:
    def __init__(self, db_path: str | None = None, parquet_dir: str | None = None):
        self.db_path = db_path or config.DB_PATH
        self.parquet_dir = parquet_dir or config.PARQUET_DIR
        os.makedirs(os.path.dirname(self.db_path) or ".", exist_ok=True)
        os.makedirs(self.parquet_dir, exist_ok=True)
        # 进程内 GC 互斥；读租约存 SQLite（查询打开文件期间跨进程可见）
        self._gc_lock = threading.Lock()

    # ---------- 连接与初始化 ----------
    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    def init_db(self) -> None:
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.executescript(_SCHEMA_SQL)
            conn.commit()
        self.cleanup_orphan_files()

    def cleanup_orphan_files(self) -> None:
        """回收无人再读的旧版本 Parquet。

        只删同时满足以下条件的文件：
        - 未被任何 street_files 指针引用；
        - 没有读租约（parquet_pins，查询打开/读取文件期间持有；
          跨进程、进程重启后同样有效）。

        GC 本身用 BEGIN IMMEDIATE 串行化：新查询登记租约与选择指针在同一
        写事务内完成，因此不会出现「刚选中旧版本、还没登记就被删」的窗口。
        每次提交/查询结束都会执行；读租约在查询 finally 中必然释放，
        所以「无人再读」的文件会被紧接着的这次回收清掉。
        """
        with self._gc_lock:
            conn = sqlite3.connect(self.db_path, timeout=30)
            conn.row_factory = sqlite3.Row
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("BEGIN IMMEDIATE")
                # 清理进程异常退出遗留的超期租约（正常查询在 finally 立即释放）
                ttl_cutoff = (
                    datetime.now(timezone.utc).timestamp() - config.PIN_TTL_SECONDS
                )
                stale = [
                    row["pin_id"]
                    for row in conn.execute("SELECT pin_id, created_at FROM parquet_pins")
                    if _parse_iso_ts(row["created_at"]) < ttl_cutoff
                ]
                if stale:
                    conn.executemany(
                        "DELETE FROM parquet_pins WHERE pin_id=?", [(p,) for p in stale]
                    )
                referenced = {
                    row["parquet_path"]
                    for row in conn.execute("SELECT parquet_path FROM street_files")
                }
                pinned = {
                    row["parquet_path"]
                    for row in conn.execute("SELECT parquet_path FROM parquet_pins")
                }
                if os.path.isdir(self.parquet_dir):
                    for fname in os.listdir(self.parquet_dir):
                        if not (fname.endswith(".parquet") or fname.endswith(".parquet.tmp")):
                            continue
                        full = os.path.join(self.parquet_dir, fname)
                        if full in referenced or full in pinned:
                            continue
                        try:
                            os.remove(full)
                        except OSError:
                            pass
                conn.commit()
            finally:
                conn.close()

    # ---------- 提交 ----------
    def submit_batch(self, action: str, raw_records: Any) -> dict:
        # 1) 纯内存校验，任何一条不过则整批退回
        if not isinstance(raw_records, list):
            reason = "请求体必须是记录数组"
            self._log_batch(action, [], "rejected", reason)
            raise ValidationError(reason)
        if not raw_records:
            reason = "批次不能为空"
            self._log_batch(action, [], "rejected", reason)
            raise ValidationError(reason)
        if len(raw_records) > config.MAX_BATCH_RECORDS:
            reason = f"单批记录数超过上限 {config.MAX_BATCH_RECORDS}"
            self._log_batch(action, [], "rejected", reason)
            raise ValidationError(reason)
        try:
            records = [validate_record(r, action) for r in raw_records]
        except ValidationError as exc:
            self._log_batch(action, [], "rejected", str(exc))
            raise

        req_hash = _request_hash(action, records)

        # 2) 幂等：完全相同的批次只计一次
        with self._connect() as conn:
            dup = conn.execute(
                "SELECT batch_id, status, reason FROM batches WHERE request_hash=? ORDER BY batch_id LIMIT 1",
                (req_hash,),
            ).fetchone()
        if dup is not None:
            if dup["status"] == "accepted":
                return {
                    "status": "duplicate",
                    "batch_id": dup["batch_id"],
                    "reason": "相同批次已提交过，原样重传只计一次",
                    "record_count": len(records),
                }
            # 之前被拒的相同批次，拒绝原因不变
            raise BatchRejected(dup["reason"] or "相同批次此前已被退回")

        # 3) 加写锁，事务内完成冲突检查 + 落库 + Parquet 版本切换
        written_files: list[str] = []
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("BEGIN IMMEDIATE")

            # 并发下二次确认幂等
            dup = conn.execute(
                "SELECT batch_id FROM batches WHERE request_hash=?", (req_hash,)
            ).fetchone()
            if dup is not None:
                conn.rollback()
                return {
                    "status": "duplicate",
                    "batch_id": dup["batch_id"],
                    "reason": "相同批次已提交过，原样重传只计一次",
                    "record_count": len(records),
                }

            # 3a) 同号同修订冲突检查
            for rec in records:
                row = conn.execute(
                    "SELECT content_hash FROM alarm_entries WHERE alarm_no=? AND revision=?",
                    (rec["alarm_no"], rec["revision"]),
                ).fetchone()
                if row is not None and row["content_hash"] != _content_hash(rec):
                    raise BatchRejected(
                        f"告警号 {rec['alarm_no']} 修订号 {rec['revision']} 内容与已留档版本冲突，整批退回"
                    )

            # 3b) 登记批次与条目，推进现行最高修订
            cur = conn.execute(
                "INSERT INTO batches(action, request_hash, record_count, status, created_at) "
                "VALUES (?, ?, ?, 'accepted', ?)",
                (action, req_hash, len(records), now_iso()),
            )
            batch_id = cur.lastrowid
            affected_streets: set[str] = set()
            seen_in_batch: dict[tuple[str, int], str] = {}

            for rec in records:
                chash = _content_hash(rec)
                key = (rec["alarm_no"], rec["revision"])
                # 批次内部同号同修订：内容一致按重复跳过，冲突整批退回
                if key in seen_in_batch:
                    if seen_in_batch[key] != chash:
                        raise BatchRejected(
                            f"批次内告警号 {rec['alarm_no']} 修订号 {rec['revision']} 出现冲突内容，整批退回"
                        )
                    continue
                seen_in_batch[key] = chash
                exists = conn.execute(
                    "SELECT 1 FROM alarm_entries WHERE alarm_no=? AND revision=?",
                    key,
                ).fetchone()
                if exists is not None:
                    # 同号同修订且内容一致：原样重传，不重复留档
                    continue

                if rec["action"] == ACTION_UPSERT:
                    conn.execute(
                        "INSERT INTO alarm_entries(alarm_no, revision, action, street, event_time, "
                        "sound_level, content_hash, batch_id, created_at) VALUES (?, ?, 'upsert', ?, ?, ?, ?, ?, ?)",
                        (
                            rec["alarm_no"],
                            rec["revision"],
                            rec["street"],
                            rec["event_time"].isoformat(),
                            rec["sound_level"],
                            chash,
                            batch_id,
                            now_iso(),
                        ),
                    )
                else:
                    conn.execute(
                        "INSERT INTO alarm_entries(alarm_no, revision, action, street, event_time, "
                        "sound_level, content_hash, batch_id, created_at) VALUES (?, ?, 'withdraw', "
                        "NULL, NULL, NULL, ?, ?, ?)",
                        (rec["alarm_no"], rec["revision"], chash, batch_id, now_iso()),
                    )

                head = conn.execute(
                    "SELECT head_revision, street, current_action FROM alarm_heads WHERE alarm_no=?",
                    (rec["alarm_no"],),
                ).fetchone()
                if head is None or rec["revision"] > head["head_revision"]:
                    # 头部归属可能换街道/撤回，旧街道也必须重算出数文件
                    if head is not None and head["street"]:
                        affected_streets.add(head["street"])
                    if rec["action"] == ACTION_UPSERT:
                        conn.execute(
                            "INSERT INTO alarm_heads(alarm_no, head_revision, current_action, street, "
                            "event_time, sound_level) VALUES (?, ?, 'upsert', ?, ?, ?) "
                            "ON CONFLICT(alarm_no) DO UPDATE SET head_revision=excluded.head_revision, "
                            "current_action='upsert', street=excluded.street, event_time=excluded.event_time, "
                            "sound_level=excluded.sound_level",
                            (
                                rec["alarm_no"],
                                rec["revision"],
                                rec["street"],
                                rec["event_time"].isoformat(),
                                rec["sound_level"],
                            ),
                        )
                        affected_streets.add(rec["street"])
                    else:
                        conn.execute(
                            "INSERT INTO alarm_heads(alarm_no, head_revision, current_action, street, "
                            "event_time, sound_level) VALUES (?, ?, 'withdraw', NULL, NULL, NULL) "
                            "ON CONFLICT(alarm_no) DO UPDATE SET head_revision=excluded.head_revision, "
                            "current_action='withdraw', street=NULL, event_time=NULL, sound_level=NULL",
                            (rec["alarm_no"], rec["revision"]),
                        )

            # 3c) 为每个受影响街道重建不可变 Parquet，并切换指针
            for street in sorted(affected_streets):
                rows = conn.execute(
                    "SELECT alarm_no, head_revision, street, event_time, sound_level "
                    "FROM alarm_heads WHERE current_action='upsert' AND street=? ORDER BY alarm_no",
                    (street,),
                ).fetchall()
                new_path = self._write_street_parquet(street, rows, conn)
                written_files.append(new_path)

            if config.FAULT_INJECT_AFTER_WRITE:
                raise RuntimeError("故障注入：Parquet 已写但 SQLite 未提交")

            conn.commit()
        except BatchRejected:
            conn.rollback()
            self._safe_unlink(written_files)
            self._log_batch(action, records, "rejected", "内容冲突，整批退回，照旧供数")
            raise
        except Exception as exc:  # 写入失败：整批退回
            conn.rollback()
            self._safe_unlink(written_files)
            reason = f"写入失败，整批退回，照旧供数：{exc}"
            self._log_batch(action, records, "rejected", reason)
            raise BatchRejected(reason) from exc
        finally:
            conn.close()
            # 失败批次删掉半成品后，指针仍指向旧文件，旧数据照旧供数；
            # 顺带回收无人读的残留半成品/旧版本。
            self._safe_cleanup()

        # 提交已成功：旧指针指向的文件已无引用，回收（仍在读租约中的文件保留）
        self._safe_cleanup()

        return {
            "status": "accepted",
            "batch_id": batch_id,
            "record_count": len(records),
            "rebuilt_streets": sorted(affected_streets),
        }

    def _write_street_parquet(
        self, street: str, rows: Iterable[sqlite3.Row], conn: sqlite3.Connection
    ) -> str:
        prev = conn.execute(
            "SELECT parquet_path, parquet_version FROM street_files WHERE street=?", (street,)
        ).fetchone()
        version = (prev["parquet_version"] + 1) if prev else 1
        fname, version = _street_filename(street, version, self.parquet_dir)
        final_path = os.path.join(self.parquet_dir, fname)
        tmp_path = final_path + ".tmp"

        alarm_nos, revisions, streets, times, ddates, levels = [], [], [], [], [], []
        for r in rows:
            dt = datetime.fromisoformat(r["event_time"])
            alarm_nos.append(r["alarm_no"])
            revisions.append(int(r["head_revision"]))
            streets.append(r["street"])
            times.append(dt)
            ddates.append(dt.date())
            levels.append(float(r["sound_level"]))

        table = pa.table(
            {
                "alarm_no": pa.array(alarm_nos, type=pa.string()),
                "revision": pa.array(revisions, type=pa.int64()),
                "street": pa.array(streets, type=pa.string()),
                "event_time": pa.array(times, type=pa.timestamp("us", tz="UTC")),
                "event_date": pa.array(ddates, type=pa.date32()),
                "sound_level": pa.array(levels, type=pa.float64()),
            },
            schema=SCHEMA,
        )
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, final_path)  # 同目录原子改名

        conn.execute(
            "INSERT INTO street_files(street, parquet_path, parquet_version, updated_at) "
            "VALUES (?, ?, ?, ?) ON CONFLICT(street) DO UPDATE SET parquet_path=excluded.parquet_path, "
            "parquet_version=excluded.parquet_version, updated_at=excluded.updated_at",
            (street, final_path, version, now_iso()),
        )
        return final_path

    def _log_batch(self, action: str, records: list[dict], status: str, reason: str | None) -> None:
        try:
            with self._connect() as conn:
                conn.execute(
                    "INSERT INTO batches(action, request_hash, record_count, status, reason, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (action, _request_hash(action, records) if records else "", len(records), status, reason, now_iso()),
                )
                conn.commit()
        except sqlite3.Error:
            pass  # 拒绝日志本身不能掩盖原始错误

    @staticmethod
    def _safe_unlink(paths: list[str]) -> None:
        for p in paths:
            try:
                os.remove(p)
            except OSError:
                pass

    def _safe_cleanup(self) -> None:
        """GC 失败不应影响本次提交/查询结果（数据已提交或已回滚）。"""
        try:
            self.cleanup_orphan_files()
        except Exception:
            pass

    # ---------- 查询 ----------
    @contextmanager
    def _pinned_version(self, street: str):
        """在同一写事务里选定已提交版本并登记读租约。

        期间即便有更正/撤回批次提交并切换了指针，本次查询仍按已选定
        版本读取该街道的唯一一份 Parquet；租约保证 GC 不会提前删掉它。
        """
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        pin_id = uuid.uuid4().hex
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT parquet_path, parquet_version FROM street_files WHERE street=?", (street,)
            ).fetchone()
            if row is None:
                conn.rollback()
                yield None
                return
            path = row["parquet_path"]
            version = row["parquet_version"]
            conn.execute(
                "INSERT INTO parquet_pins(pin_id, parquet_path, created_at) VALUES (?, ?, ?)",
                (pin_id, path, now_iso()),
            )
            conn.commit()
            try:
                yield (path, version, pin_id)
            finally:
                self._release_pin(pin_id)
        finally:
            conn.close()

    def _release_pin(self, pin_id: str) -> None:
        try:
            with self._connect() as conn:
                conn.execute("DELETE FROM parquet_pins WHERE pin_id=?", (pin_id,))
                conn.commit()
        except sqlite3.Error:
            pass
        # 查询报错/正常结束都到这里：立即尝试回收已无人读的旧文件。
        # 回收失败不能掩盖本次查询自身的异常（例如读取报错）。
        self._safe_cleanup()

    def query(self, street: str, utc_day: str) -> dict:
        """按街道 + UTC 日期取数；只打开所查街道的已提交 Parquet。"""
        try:
            target_day = date.fromisoformat(utc_day)
        except (ValueError, TypeError) as exc:
            raise ValidationError(f"UTC 日期格式应为 YYYY-MM-DD：{utc_day!r}") from exc
        if not isinstance(street, str) or not street.strip():
            raise ValidationError("street 不能为空")
        street = street.strip()

        with self._pinned_version(street) as selected:
            if selected is None:
                return {"street": street, "utc_date": target_day.isoformat(), "count": 0, "records": []}
            parquet_path, parquet_version, _pin_id = selected

            # 仅打开这一个街道、这一份已提交版本的 Parquet
            table = pq.read_table(
                parquet_path,
                columns=["alarm_no", "revision", "street", "event_time", "event_date", "sound_level"],
                filters=[("event_date", "=", target_day)],
            )
            records = []
            cols = table.to_pydict()
            for i in range(table.num_rows):
                dt: datetime = cols["event_time"][i]
                records.append(
                    {
                        "alarm_no": cols["alarm_no"][i],
                        "revision": cols["revision"][i],
                        "street": cols["street"][i],
                        "event_time": dt.astimezone(timezone.utc).isoformat(),
                        "utc_date": cols["event_date"][i].isoformat(),
                        "sound_level": cols["sound_level"][i],
                    }
                )
            records.sort(key=lambda r: r["alarm_no"])

        return {
            "street": street,
            "utc_date": target_day.isoformat(),
            "count": len(records),
            "parquet_version": parquet_version,
            "parquet_file": os.path.basename(parquet_path),
            "records": records,
        }

    # ---------- 管理视图（演示/自检用） ----------
    def state(self) -> dict:
        with self._connect() as conn:
            batches = [dict(r) for r in conn.execute(
                "SELECT batch_id, action, record_count, status, reason, created_at "
                "FROM batches ORDER BY batch_id"
            )]
            entries = [dict(r) for r in conn.execute(
                "SELECT alarm_no, revision, action, street, event_time, sound_level, batch_id "
                "FROM alarm_entries ORDER BY alarm_no, revision"
            )]
            heads = [dict(r) for r in conn.execute(
                "SELECT alarm_no, head_revision, current_action, street, event_time, sound_level "
                "FROM alarm_heads ORDER BY alarm_no"
            )]
            files = [dict(r) for r in conn.execute(
                "SELECT street, parquet_path, parquet_version, updated_at "
                "FROM street_files ORDER BY street"
            )]
        for f in files:
            f["parquet_file"] = os.path.basename(f.pop("parquet_path"))
        return {"batches": batches, "entries": entries, "heads": heads, "street_files": files}
