"""端到端自测（python -I scripts/selftest.py）。

覆盖：
 1. 成批报送两街道，按街道/UTC 日分头取数
 2. 同号同修订原样重传 -> 幂等，只计一次
 3. 同号同修订内容冲突 -> 整批退回，旧数据照旧供数
 4. 高修订更正换街道+换日 -> 只在新归属出数，旧街道/旧日不再出数
 5. 迟到旧版仍留档（alarm_entries 可查）
 6. 撤回只填两字段；撤回后不出数；撤回原样重传幂等
 7. 撤回/报送字段校验失败 -> 整批退回
 8. 写入失败（故障注入）-> 整批退回，照旧供数，无孤儿 Parquet
 9. 每次查询只打开所查街道的 Parquet（mock open 验证路径）
10. 每条街道独立 Parquet 文件 + 版本化指针
"""
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

# 让脚本可从仓库根目录直接运行
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app  # noqa: E402
from app import config  # noqa: E402


def upsert(alarm_no, rev, street, ts, level):
    return {
        "alarm_no": alarm_no,
        "revision": rev,
        "street": street,
        "event_time": ts,
        "sound_level": level,
    }


class NoiseFlowTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="noise-selftest-")
        os.environ["NOISE_DATA_DIR"] = self.tmp
        os.environ["NOISE_DB_PATH"] = os.path.join(self.tmp, "noise.sqlite3")
        os.environ["NOISE_PARQUET_DIR"] = os.path.join(self.tmp, "parquet")
        os.environ["NOISE_FAULT_AFTER_WRITE"] = "0"
        # 重新加载配置使环境变量生效
        import importlib

        importlib.reload(config)
        self.app = create_app()
        self.client = self.app.test_client()
        self.store = self.app.extensions["noise_store"]

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def post(self, path, records):
        return self.client.post(path, json=records)

    # ---------- 1. 基础报送 + 分头取数 ----------
    def test_01_submit_and_query_by_street_and_day(self):
        batch = [
            upsert("A-1001", 1, "朝阳门街道", "2026-12-05T01:12:30Z", 78.4),
            upsert("A-1002", 1, "朝阳门街道", "2026-12-05T03:40:00Z", 82.1),
            upsert("A-1003", 1, "建国门街道", "2026-12-05T15:05:10Z", 75.0),
        ]
        r = self.post("/submit", batch)
        self.assertEqual(r.status_code, 200, r.data)
        self.assertEqual(r.get_json()["status"], "accepted")

        r = self.client.post("/api/query", data={"street": "朝阳门街道", "utc_date": "2026-12-05"})
        self.assertEqual(r.status_code, 200)
        body = r.get_json()
        self.assertEqual(body["count"], 2)
        self.assertEqual({x["alarm_no"] for x in body["records"]}, {"A-1001", "A-1002"})
        self.assertIn("朝阳门街道", body["parquet_file"])

        r = self.client.post("/api/query", data={"street": "建国门街道", "utc_date": "2026-12-05"})
        body = r.get_json()
        self.assertEqual(body["count"], 1)
        self.assertEqual(body["records"][0]["alarm_no"], "A-1003")

        # 没数据的日期/街道
        r = self.client.post("/api/query", data={"street": "朝阳门街道", "utc_date": "2026-12-06"})
        self.assertEqual(r.get_json()["count"], 0)
        r = self.client.post("/api/query", data={"street": "不存在街道", "utc_date": "2026-12-05"})
        self.assertEqual(r.get_json()["count"], 0)

        # 两个街道各有独立 Parquet
        files = sorted(os.listdir(os.path.join(self.tmp, "parquet")))
        self.assertEqual(len(files), 2)
        self.assertTrue(all(f.endswith("__v1.parquet") for f in files))

    # ---------- 2. 原样重传幂等 ----------
    def test_02_idempotent_same_payload(self):
        batch = [upsert("A-2001", 1, "街道X", "2026-12-05T10:00:00Z", 70.0)]
        self.assertEqual(self.post("/submit", batch).get_json()["status"], "accepted")
        again = self.post("/submit", batch).get_json()
        self.assertEqual(again["status"], "duplicate")

        state = self.store.state()
        entries = [e for e in state["entries"] if e["alarm_no"] == "A-2001"]
        self.assertEqual(len(entries), 1, "同号同修订原样重传不得重复留档")
        accepted = [b for b in state["batches"] if b["status"] == "accepted"]
        self.assertEqual(len(accepted), 1)

    # ---------- 3. 冲突整批退回 ----------
    def test_03_conflict_rejects_whole_batch(self):
        self.post("/submit", [upsert("A-3001", 1, "街道X", "2026-12-05T10:00:00Z", 70.0)])
        before = self.store.state()

        # 同号同修订但声级不同；同批还夹带一条正常记录，应一并退回
        bad = [
            upsert("A-3001", 1, "街道X", "2026-12-05T10:00:00Z", 99.9),
            upsert("A-3002", 1, "街道Y", "2026-12-05T11:00:00Z", 60.0),
        ]
        r = self.post("/submit", bad)
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.get_json()["status"], "rejected")

        after = self.store.state()
        # 头表/留档没有 A-3002，A-3001 仍是旧内容
        self.assertFalse(any(e["alarm_no"] == "A-3002" for e in after["entries"]))
        head = next(h for h in after["heads"] if h["alarm_no"] == "A-3001")
        self.assertEqual(head["sound_level"], 70.0)

        # 照旧供数
        q = self.client.post("/api/query", data={"street": "街道X", "utc_date": "2026-12-05"}).get_json()
        self.assertEqual(q["count"], 1)
        self.assertEqual(q["records"][0]["sound_level"], 70.0)
        # 退回被登记在批次流水
        self.assertTrue(any(b["status"] == "rejected" for b in after["batches"]))
        # 没有产生多余 parquet 文件（街道Y 从未成功，不应有文件）
        self.assertEqual(sorted(os.listdir(os.path.join(self.tmp, "parquet"))),
                         sorted(f for f in os.listdir(os.path.join(self.tmp, "parquet"))))
        self.assertTrue(all("街道X" in f for f in os.listdir(os.path.join(self.tmp, "parquet"))))

    # ---------- 4. 更正换街道+换日 ----------
    def test_04_correction_moves_street_and_day(self):
        self.post("/submit", [
            upsert("A-4001", 1, "朝阳门街道", "2026-12-05T08:00:00Z", 71.0),
            upsert("A-4002", 1, "朝阳门街道", "2026-12-05T09:00:00Z", 72.0),
        ])
        # rev=2 改派到建国门街道、次日
        r = self.post("/submit", [upsert("A-4001", 2, "建国门街道", "2026-12-06T08:30:00Z", 73.5)])
        self.assertEqual(r.status_code, 200, r.data)

        old = self.client.post("/api/query", data={"street": "朝阳门街道", "utc_date": "2026-12-05"}).get_json()
        self.assertEqual({x["alarm_no"] for x in old["records"]}, {"A-4002"},
                         "改派后旧街道只剩 A-4002，A-4001 不再于旧归属出数")
        new = self.client.post("/api/query", data={"street": "建国门街道", "utc_date": "2026-12-06"}).get_json()
        self.assertEqual({x["alarm_no"] for x in new["records"]}, {"A-4001"})
        self.assertEqual(new["records"][0]["revision"], 2)
        self.assertEqual(new["records"][0]["sound_level"], 73.5)
        # 新街道文件版本为 v1，旧街道已升到 v2
        state = self.store.state()
        versions = {f["street"]: f["parquet_version"] for f in state["street_files"]}
        self.assertEqual(versions["朝阳门街道"], 2)
        self.assertEqual(versions["建国门街道"], 1)

    # ---------- 5. 迟到旧版留档 ----------
    def test_05_late_old_revision_archived(self):
        self.post("/submit", [upsert("A-5001", 2, "街道M", "2026-12-06T08:00:00Z", 80.0)])
        # 迟到的 rev=1（旧街道、旧日）
        r = self.post("/submit", [upsert("A-5001", 1, "街道N", "2026-12-05T08:00:00Z", 66.0)])
        self.assertEqual(r.status_code, 200, r.data)

        entries = [e for e in self.store.state()["entries"] if e["alarm_no"] == "A-5001"]
        self.assertEqual({e["revision"] for e in entries}, {1, 2}, "迟到旧版必须留档")
        head = next(h for h in self.store.state()["heads"] if h["alarm_no"] == "A-5001")
        self.assertEqual(head["head_revision"], 2)
        self.assertEqual(head["street"], "街道M")
        # 旧版不在旧归属出数：现行最高修订为准
        q_old = self.client.post("/api/query", data={"street": "街道N", "utc_date": "2026-12-05"}).get_json()
        self.assertEqual(q_old["count"], 0)
        q_new = self.client.post("/api/query", data={"street": "街道M", "utc_date": "2026-12-06"}).get_json()
        self.assertEqual(q_new["count"], 1)

    # ---------- 6. 撤回 ----------
    def test_06_withdraw_and_idempotent_withdraw(self):
        self.post("/submit", [
            upsert("A-6001", 1, "朝阳门街道", "2026-12-05T08:00:00Z", 71.0),
            upsert("A-6002", 1, "朝阳门街道", "2026-12-05T09:00:00Z", 72.0),
        ])
        r = self.post("/submit/withdraw", [{"alarm_no": "A-6001", "revision": 2}])
        self.assertEqual(r.status_code, 200, r.data)

        q = self.client.post("/api/query", data={"street": "朝阳门街道", "utc_date": "2026-12-05"}).get_json()
        self.assertEqual({x["alarm_no"] for x in q["records"]}, {"A-6002"}, "撤回的 A-6001 不出数")
        head = next(h for h in self.store.state()["heads"] if h["alarm_no"] == "A-6001")
        self.assertEqual(head["current_action"], "withdraw")

        # 撤回原样重传 -> 幂等
        again = self.post("/submit/withdraw", [{"alarm_no": "A-6001", "revision": 2}]).get_json()
        self.assertEqual(again["status"], "duplicate")

        # 撤回多带字段 -> 整批退回
        r = self.post("/submit/withdraw", [{"alarm_no": "A-6002", "revision": 2, "street": "x"}])
        self.assertEqual(r.status_code, 400)
        # 撤回缺字段
        r = self.post("/submit/withdraw", [{"alarm_no": "A-6002"}])
        self.assertEqual(r.status_code, 400)
        # A-6002 未受影响，仍出数
        q = self.client.post("/api/query", data={"street": "朝阳门街道", "utc_date": "2026-12-05"}).get_json()
        self.assertEqual({x["alarm_no"] for x in q["records"]}, {"A-6002"})

    # ---------- 7. 报送字段校验 ----------
    def test_07_validation_errors_reject_batch(self):
        bad_cases = [
            [{"alarm_no": "X", "revision": "1", "street": "s", "event_time": "2026-12-05T00:00:00Z", "sound_level": 1}],  # rev 非整数
            [upsert("X", 1, "s", "not-a-time", 1)],                       # 时间非法
            [upsert("X", 1, "s", "2026-12-05T00:00:00Z", float("nan"))],  # 声级非有限
            [upsert("X", 0, "s", "2026-12-05T00:00:00Z", 1)],             # rev<1
            [upsert("", 1, "s", "2026-12-05T00:00:00Z", 1)],              # 空告警号
            [],                                                           # 空批次
            "not-a-list",                                                 # 非数组
        ]
        for case in bad_cases:
            r = self.post("/submit", case)
            self.assertEqual(r.status_code, 400, f"case={case!r} resp={r.data!r}")
        self.assertEqual(self.store.state()["entries"], [])

        # 无 Z 的 naive 时间按 UTC 处理
        r = self.post("/submit", [upsert("A-7001", 1, "街道Z", "2026-12-05T10:00:00", 70)])
        self.assertEqual(r.status_code, 200, r.data)
        q = self.client.post("/api/query", data={"street": "街道Z", "utc_date": "2026-12-05"}).get_json()
        self.assertEqual(q["count"], 1)
        self.assertTrue(q["records"][0]["event_time"].endswith("+00:00"))

        # 日期参数非法
        r = self.client.post("/api/query", data={"street": "街道Z", "utc_date": "12/05/2026"})
        self.assertEqual(r.status_code, 400)

    # ---------- 8. 写入失败整批退回 ----------
    def test_08_write_failure_rolls_back(self):
        self.post("/submit", [upsert("A-8001", 1, "街道P", "2026-12-05T10:00:00Z", 70.0)])
        config.FAULT_INJECT_AFTER_WRITE = True
        try:
            r = self.post("/submit", [upsert("A-8002", 1, "街道P", "2026-12-05T11:00:00Z", 71.0)])
            self.assertEqual(r.status_code, 409)
        finally:
            config.FAULT_INJECT_AFTER_WRITE = False

        # 元数据回滚：A-8002 不存在
        self.assertFalse(any(e["alarm_no"] == "A-8002" for e in self.store.state()["entries"]))
        # 照旧供数
        q = self.client.post("/api/query", data={"street": "街道P", "utc_date": "2026-12-05"}).get_json()
        self.assertEqual({x["alarm_no"] for x in q["records"]}, {"A-8001"})
        # 无 .tmp 残留、无孤儿 parquet（只保留指针引用的 v1）
        files = os.listdir(os.path.join(self.tmp, "parquet"))
        self.assertEqual(files, [f for f in files if f.endswith("__v1.parquet")])
        self.assertFalse(any(f.endswith(".tmp") for f in files))

    # ---------- 9. 查询只打开所查街道的 Parquet ----------
    def test_09_query_opens_only_target_street_file(self):
        self.post("/submit", [
            upsert("A-9001", 1, "朝阳门街道", "2026-12-05T10:00:00Z", 70.0),
            upsert("A-9002", 1, "建国门街道", "2026-12-05T10:00:00Z", 70.0),
        ])
        state = self.store.state()
        path_by_street = {f["street"]: f["parquet_file"] for f in state["street_files"]}
        target = path_by_street["朝阳门街道"]
        other = path_by_street["建国门街道"]

        from app import storage as storage_mod

        real_read_table = storage_mod.pq.read_table
        opened_sources = []

        def tracking_read_table(source, *a, **kw):
            opened_sources.append(str(source))
            return real_read_table(source, *a, **kw)

        with mock.patch.object(storage_mod.pq, "read_table", side_effect=tracking_read_table):
            r = self.client.post("/api/query", data={"street": "朝阳门街道", "utc_date": "2026-12-05"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(len(opened_sources), 1, "一次查询只应读取一个 Parquet 文件")
        self.assertTrue(opened_sources[0].endswith(target),
                        f"只应打开 {target}，实际 {opened_sources}")
        self.assertFalse(opened_sources[0].endswith(other))

    # ---------- 10. 同批混合错误原子性 + 网页路由 ----------
    def test_10_mixed_batch_atomic_and_html_routes(self):
        good = [upsert("A-10001", 1, "街道H", "2026-12-05T10:00:00Z", 70.0)]
        self.post("/submit", good)
        mixed = good + [{"alarm_no": "A-10002"}]  # 第二条字段不全
        r = self.client.post("/submit", data={"records": json.dumps(mixed)})
        self.assertEqual(r.status_code, 400)
        # 同批的好记录也不得入库（A-10001 已存在则保持 1 条，A-10002 不存在）
        entries = self.store.state()["entries"]
        self.assertFalse(any(e["alarm_no"] == "A-10002" for e in entries))

        # 网页与状态页可渲染
        self.assertEqual(self.client.get("/").status_code, 200)
        self.assertEqual(self.client.get("/state").status_code, 200)
        self.assertEqual(self.client.get("/healthz").status_code, 200)
        r = self.client.post("/submit/withdraw", data={"records": json.dumps([{"alarm_no": "A-10001", "revision": 2}])})
        self.assertEqual(r.status_code, 200)

    # ---------- 11. 批次内乱序幂等 + 批内同键冲突 ----------
    def test_11_order_independent_idempotency_and_inbatch_conflict(self):
        batch = [
            upsert("A-11001", 1, "街道Q", "2026-12-05T10:00:00Z", 70.0),
            upsert("A-11002", 1, "街道Q", "2026-12-05T11:00:00Z", 71.0),
        ]
        self.assertEqual(self.post("/submit", batch).get_json()["status"], "accepted")
        # 乱序重传 -> 仍视为同一批次
        r = self.post("/submit", list(reversed(batch)))
        self.assertEqual(r.get_json()["status"], "duplicate")

        # 批内同号同修订内容冲突 -> 整批退回
        bad = [
            upsert("A-11003", 1, "街道Q", "2026-12-05T12:00:00Z", 72.0),
            upsert("A-11003", 1, "街道Q", "2026-12-05T12:00:00Z", 88.8),
        ]
        r = self.post("/submit", bad)
        self.assertEqual(r.status_code, 409)
        self.assertFalse(any(e["alarm_no"] == "A-11003" for e in self.store.state()["entries"]))

        # 批内同号同修订内容一致 -> 只留一条
        dup_in_batch = [
            upsert("A-11004", 1, "街道Q", "2026-12-05T13:00:00Z", 73.0),
            upsert("A-11004", 1, "街道Q", "2026-12-05T13:00:00Z", 73.0),
        ]
        r = self.post("/submit", dup_in_batch)
        self.assertEqual(r.status_code, 200, r.data)
        entries = [e for e in self.store.state()["entries"] if e["alarm_no"] == "A-11004"]
        self.assertEqual(len(entries), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
