"""发送记录管理优化的端到端测试（FastAPI TestClient）。

覆盖：
  - 紧凑响应不装载完整段表、每路每页 <= 50 段、保留原统计；
  - 按发送次序分页翻查本代全部记录（含本地归档中的已确认段）；
  - 常驻内存段数只随未确认段数 + 单页大小增长；
  - TCP ACK 只处理未确认队列、不扫描已确认历史段（行为等价性）；
  - 浏览历史页时新发送不挤动页内记录，ACK 只改确认标记；
  - 断开仍可查；重连清空该路旧段表且旧游标 409；重置清空两路；
  - 默认 API 仍返回完整段表。
"""
from __future__ import annotations

import glob
import os
import shutil
import sys
import unittest

sys.path.insert(0, ".")
from fastapi.testclient import TestClient  # noqa: E402

from app import engine as engine_mod  # noqa: E402
from app.main import app  # noqa: E402

MSS = 2048
INIT_DSN = 4000
ARCHIVE_DIR = os.path.join("data", "archive")


class SegmentStoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = os.path.join("data", f"test-archive-{os.getpid()}")
        if os.path.exists(self.tmp):
            shutil.rmtree(self.tmp)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _seg(self, seq_tcp, length=100, kind="data", origin=None):
        return engine_mod.Segment(
            kind=kind,
            dsn_start=seq_tcp, dsn_end=seq_tcp + length,
            tcp_seq=seq_tcp, tcp_end=seq_tcp + length,
            incarnation=1, origin=origin,
        )

    def test_resident_size_bounded_by_unacked_plus_page(self):
        store = engine_mod.SegmentStore("A", 1, self.tmp)
        # 发送 200 段，全部 ACK：常驻只剩 recent_acked（<= PAGE_CAP），
        # 200 段全部已追加进本地归档（recent 是归档之上的常驻窗口）
        for i in range(200):
            store.add(self._seg(i * 100))
        store.mark_acked(200 * 100)
        self.assertEqual(store.total_sent, 200)
        self.assertEqual(store.total_acked, 200)
        self.assertEqual(len(store.unacked), 0)
        self.assertEqual(len(store.recent_acked), engine_mod.PAGE_CAP)
        self.assertEqual(store.summary()["resident_segments"],
                         engine_mod.PAGE_CAP)
        # 归档包含全部 200 个已确认段，按发送次序排列
        archived = store.archive.read_window(1, 201)
        self.assertEqual([s.seq for s in archived], list(range(1, 201)))
        # 常驻 recent 是归档中最新的 50 个
        self.assertEqual(
            [s.seq for s in store.recent_acked], list(range(151, 201)),
        )

        # 再发 60 段不 ACK：常驻 = 50 已确认 + 60 未确认，与历史总量无关
        for i in range(200, 260):
            store.add(self._seg(i * 100))
        self.assertEqual(store.summary()["resident_segments"],
                         engine_mod.PAGE_CAP + 60)
        store.close()

    def test_ack_only_touches_unacked_queue(self):
        store = engine_mod.SegmentStore("A", 1, self.tmp)
        for i in range(120):
            store.add(self._seg(i * 100))
        # 先确认前 100 段（全部落归档，最新 50 留在 recent）
        store.mark_acked(100 * 100)
        # 之后的 ACK 只弹未确认队列：此前已归档的 1..100 不被重新扫描/改写
        store.mark_acked(105 * 100)
        first_100 = store.archive.read_window(1, 101)
        self.assertEqual([s.seq for s in first_100], list(range(1, 101)))
        # recent 窗口整体向后滑 5 个（51..100 -> 56..105），没有重扫旧段
        self.assertEqual(
            [s.seq for s in store.recent_acked], list(range(56, 106)),
        )
        self.assertEqual(len(store.unacked), 15)
        # 全部确认
        store.mark_acked(120 * 100)
        self.assertEqual(len(store.unacked), 0)
        self.assertEqual(len(store.recent_acked), engine_mod.PAGE_CAP)
        self.assertEqual(
            [s.seq for s in store.recent_acked], list(range(71, 121)),
        )
        store.close()

    def test_pagination_in_send_order_and_append_stability(self):
        store = engine_mod.SegmentStore("A", 1, self.tmp)
        for i in range(130):
            store.add(self._seg(i * 100))
        store.mark_acked(130 * 100)
        # 第 1 页：seq 1..50；第 2 页：51..100；第 3 页：50? -> 101..130
        p1 = store.get_page(1, 50)
        self.assertEqual([s["seq"] for s in p1["segments"]],
                         list(range(1, 51)))
        self.assertEqual(p1["page_count"], 3)
        p2 = store.get_page(2, 50)
        self.assertEqual([s["seq"] for s in p2["segments"]],
                         list(range(51, 101)))
        # 新发送（追加）不挤动已有页内记录
        for i in range(130, 160):
            store.add(self._seg(i * 100))
        p2_again = store.get_page(2, 50)
        self.assertEqual(
            [s["seq"] for s in p2_again["segments"]],
            list(range(51, 101)),
        )
        p4 = store.get_page(4, 50)
        self.assertEqual([s["seq"] for s in p4["segments"]],
                         list(range(151, 161)))
        # 页大小越界 / 页码越界
        with self.assertRaises(engine_mod.CompactPageError):
            store.get_page(1, 51)
        with self.assertRaises(engine_mod.CompactPageError):
            store.get_page(5, 50)
        store.close()

    def test_rotate_destroys_old_generation(self):
        store = engine_mod.SegmentStore("A", 1, self.tmp)
        for i in range(80):
            store.add(self._seg(i * 100))
        store.mark_acked(80 * 100)
        path = store.archive.path
        self.assertTrue(os.path.exists(path))
        store.rotate(2)
        self.assertFalse(os.path.exists(path))
        self.assertEqual(store.total_sent, 0)
        self.assertEqual(store.get_page(1, 50)["segments"], [])
        store.close()


class ApiDrillTest(unittest.TestCase):
    def setUp(self):
        self.c = TestClient(app)
        r = self.c.post("/api/reset")
        self.assertEqual(r.status_code, 200, r.text)

    def s(self, **params):
        return self.c.get("/api/state", params=params).json()

    def write(self, size=MSS, compact=False):
        params = {"compact": "1"} if compact else {}
        r = self.c.post("/api/write", params=params, json={"size": size})
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def tcp_ack(self, name, ack, compact=False):
        params = {"compact": "1"} if compact else {}
        r = self.c.post(f"/api/subflow/{name}/tcp-ack",
                        params=params, json={"ack_no": ack})
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def data_ack(self, dsn, compact=False):
        params = {"compact": "1"} if compact else {}
        r = self.c.post("/api/data-ack", params=params,
                        json={"ack_dsn": dsn})
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def page(self, name, page, incarnation=None, page_size=50, epoch=None):
        params = {"page": page, "page_size": page_size}
        if incarnation is not None:
            params["incarnation"] = incarnation
        if epoch is not None:
            params["epoch"] = epoch
        return self.c.get(f"/api/subflow/{name}/segments", params=params)

    # ------------------------------------------------------------------
    def test_01_default_api_still_returns_full_segment_table(self):
        for _ in range(8):
            self.write(MSS)
        st = self.s()
        self.assertIn("segments", st["subflows"]["A"])
        self.assertNotIn("segment_page", st["subflows"]["A"])
        self.assertEqual(len(st["subflows"]["A"]["segments"]), 4)
        self.assertFalse(st["compact"])

    def test_02_compact_response_never_carries_full_table(self):
        for _ in range(8):
            self.write(MSS, compact=True)
        st = self.s(compact=1, page=1, page_size=50)
        self.assertTrue(st["compact"])
        for name in ("A", "B"):
            f = st["subflows"][name]
            self.assertNotIn("segments", f)              # 无完整段表
            self.assertIn("segment_page", f)
            self.assertLessEqual(len(f["segment_page"]["segments"]), 50)
            # 原统计全部保留
            for key in ("bytes_sent", "bytes_acked", "ack_events",
                        "retrans_sent", "snd_una", "send_nxt",
                        "window_in_use", "window_available",
                        "unacked_dsn_ranges"):
                self.assertIn(key, f)
        # 操作类紧凑响应同样不携带完整段表
        st = self.tcp_ack("A", st["subflows"]["A"]["send_nxt"], compact=True)
        self.assertNotIn("segments", st["subflows"]["A"])

    def test_03_long_run_pagination_archive_and_resident_bound(self):
        # 长程演练：循环“写满窗口 -> 两级确认 -> 继续写”，制造大量历史段
        rounds = 40
        for _ in range(rounds):
            for _ in range(8):           # 每轮写入 16 KiB
                self.write(MSS)
            st = self.s()
            nxt = st["connection"]["write_nxt"]
            self.data_ack(nxt)
            for name in ("A", "B"):
                self.tcp_ack(name, st["subflows"][name]["send_nxt"])
        # 每路总段数以引擎实际调度为准（轮转 + 窗口/补发约束），
        # 这里要验证的是：历史段远超单页、常驻内存仍有界、分页可全量翻回
        st = self.s()
        per_flow = len(st["subflows"]["A"]["segments"])
        self.assertGreater(per_flow, 100)          # 确实是长程历史
        # 紧凑响应：常驻段数 = 最近 50 已确认 + 0 未确认，与历史总量无关
        compact = self.s(compact=1)
        info_a = compact["subflows"]["A"]["segment_store"]
        self.assertEqual(info_a["total_segments"], per_flow)
        self.assertEqual(info_a["unacked_count"], 0)
        self.assertEqual(info_a["recent_acked_count"], 50)
        self.assertEqual(info_a["resident_segments"], 50)
        # B 路同样有界
        info_b = compact["subflows"]["B"]["segment_store"]
        self.assertLessEqual(
            info_b["resident_segments"], 50 + info_b["unacked_count"],
        )

        # 分页可按发送次序翻回本代全部记录（含归档），每页 <= 50
        expected_pages = (per_flow + 49) // 50
        seen = []
        for p in range(1, expected_pages + 1):
            r = self.page("A", p)
            self.assertEqual(r.status_code, 200, r.text)
            data = r.json()
            self.assertLessEqual(len(data["segments"]), 50)
            seen.extend(s["seq"] for s in data["segments"])
        self.assertEqual(seen, list(range(1, per_flow + 1)))
        # 归档文件确实落盘
        files = glob.glob(os.path.join(ARCHIVE_DIR, "flow-A-*.jsonl"))
        self.assertTrue(files)

    def test_04_page_append_stability_and_ack_marker_update(self):
        for _ in range(8):
            self.write(MSS)
        # 用 page_size=4 分页：每路 4 段恰好占满第 1 页
        r1 = self.page("A", 1, page_size=4)
        self.assertEqual(r1.status_code, 200)
        before = r1.json()
        self.assertEqual([s["seq"] for s in before["segments"]], [1, 2, 3, 4])
        inc = before["incarnation"]
        ep = before["epoch"]
        # ACK 前两段后翻同一页：页内 seq 集合不变，仅确认标记变化
        st = self.s()
        first_two_end = st["subflows"]["A"]["segments"][1]["tcp_range"][1]
        self.tcp_ack("A", first_two_end)
        r2 = self.page("A", 1, incarnation=inc, page_size=4, epoch=ep)
        self.assertEqual(r2.status_code, 200)
        after = r2.json()
        self.assertEqual(
            [s["seq"] for s in after["segments"]], [1, 2, 3, 4],
        )
        flags = {s["seq"]: s["acked"] for s in after["segments"]}
        self.assertEqual(flags, {1: True, 2: True, 3: False, 4: False})
        # 继续写入：新段只追加，第 1 页内容不动
        for _ in range(8):
            self.write(MSS)
        r3 = self.page("A", 1, incarnation=inc, page_size=4, epoch=ep)
        self.assertEqual(
            [s["seq"] for s in r3.json()["segments"]], [1, 2, 3, 4],
        )
        # 新段从 seq 5 起顺序追加（窗口约束下本批实际段数以引擎为准），
        # 浏览历史页时不会被挤动；第 2 页若存在则首条必为 seq 5
        total_after = len(self.s()["subflows"]["A"]["segments"])
        self.assertGreater(total_after, 4)
        r4 = self.page("A", 2, incarnation=inc, page_size=4, epoch=ep)
        self.assertEqual(r4.json()["segments"][0]["seq"], 5)
        self.assertEqual(
            [s["seq"] for s in r4.json()["segments"]],
            list(range(5, 5 + len(r4.json()["segments"]))),
        )
        # 同纪元同代次游标被服务端接受
        self.assertEqual(r3.json()["epoch"], ep)

    def test_05_disconnect_keeps_history_queryable(self):
        for _ in range(8):
            self.write(MSS)
        r = self.c.post("/api/subflow/A/disconnect")
        self.assertEqual(r.status_code, 200)
        # 断开期间仍可翻查 A 的段表（含未确认段）
        r = self.page("A", 1)
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual(len(data["segments"]), 4)
        self.assertTrue(any(not s["acked"] for s in data["segments"]))
        # 断开后不能收 TCP ACK
        r = self.c.post("/api/subflow/A/tcp-ack", json={"ack_no": 1})
        self.assertEqual(r.status_code, 400)

    def test_06_reconnect_clears_flow_and_stale_cursor_409(self):
        for _ in range(8):
            self.write(MSS)
        old = self.page("A", 1).json()
        self.assertEqual(old["incarnation"], 1)
        old_epoch = old["epoch"]
        # 断开 -> 重连：该路旧段表清空、代次 +1、纪元 +1
        self.c.post("/api/subflow/A/disconnect")
        r = self.c.post("/api/subflow/A/reconnect", json={})
        self.assertEqual(r.status_code, 200)
        new = r.json()["subflows"]["A"]
        self.assertEqual(new["incarnation"], 2)
        self.assertEqual(new["epoch"], old_epoch + 1)
        # 重连 pump 可能已用新代次补发，但任何残留段都属于第 2 代、
        # seq 从 1 重新编号——旧代（incarnation=1）记录已被整代清空
        st = self.s()
        for seg in st["subflows"]["A"]["segments"]:
            self.assertEqual(seg["incarnation"], 2)
        old_generation = [s for s in st["subflows"]["A"]["segments"]
                          if s["incarnation"] == 1]
        self.assertEqual(old_generation, [])
        # B 完全不受影响
        self.assertEqual(len(st["subflows"]["B"]["segments"]), 4)
        # 旧游标（旧代次或旧纪元）翻页 -> 409 并提示失效
        r = self.page("A", 1, incarnation=1, epoch=old_epoch)
        self.assertEqual(r.status_code, 409)
        self.assertIn("失效", r.json()["detail"])
        # 只带旧纪元、代次恰好也回到 1 的场景由 reset 用例覆盖
        # 不带游标按新代次查：只返回第 2 代记录（pump 补发的新段）
        r = self.page("A", 1)
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual(data["incarnation"], 2)
        self.assertTrue(all(s["incarnation"] == 2 for s in data["segments"]))
        self.assertTrue(all(s["seq"] >= 1 for s in data["segments"]))
        # 旧归档文件已销毁，新代次归档另起文件
        old_files = glob.glob(os.path.join(ARCHIVE_DIR, "flow-A-inc1.jsonl"))
        self.assertEqual(old_files, [])

    def test_07_reset_clears_both_flows_and_cursors(self):
        for _ in range(8):
            self.write(MSS)
        cur_a = self.page("A", 1).json()
        cur_b = self.page("B", 1).json()
        r = self.c.post("/api/reset")
        self.assertEqual(r.status_code, 200)
        # 重置后代次回到 1，但纪元已 +1：两路旧游标全部失效
        self.assertEqual(
            self.page("A", 1, incarnation=cur_a["incarnation"],
                      epoch=cur_a["epoch"]).status_code,
            409,
        )
        self.assertEqual(
            self.page("B", 1, incarnation=cur_b["incarnation"],
                      epoch=cur_b["epoch"]).status_code,
            409,
        )
        # 只带旧纪元也能识别（即便代次数字相同）
        self.assertEqual(
            self.page("A", 1, epoch=cur_a["epoch"]).status_code, 409,
        )
        st = self.s()
        self.assertEqual(st["subflows"]["A"]["segments"], [])
        self.assertEqual(st["subflows"]["B"]["segments"], [])
        # 归档目录已清空
        self.assertEqual(
            glob.glob(os.path.join(ARCHIVE_DIR, "*.jsonl")), [],
        )

    def test_08_compact_page_size_capped(self):
        r = self.c.get("/api/state",
                       params={"compact": 1, "page_size": 51})
        self.assertEqual(r.status_code, 422)  # FastAPI Query 约束拦截
        r = self.c.get("/api/subflow/A/segments",
                       params={"page": 1, "page_size": 0})
        self.assertEqual(r.status_code, 422)

    def test_09_two_level_semantics_unchanged_under_new_store(self):
        # 与旧测试相同的交错场景，验证两级确认/窗口/补发语义在新存储下不变
        for _ in range(8):
            self.write(MSS)
        self.data_ack(10240)
        st = self.s()
        self.assertEqual(st["connection"]["reclaim_base"], INIT_DSN)
        self.tcp_ack("A", 5096)
        st = self.s()
        self.assertEqual(st["connection"]["bytes_reclaimed"], 2 * MSS)
        self.assertEqual(st["subflows"]["A"]["window_available"], 4096)
        r = self.c.post("/api/subflow/A/disconnect")
        self.assertEqual(r.status_code, 200)
        st = self.tcp_ack("B", 6096)
        retrans = [s for s in st["subflows"]["B"]["segments"]
                   if s["kind"] == "retrans"]
        self.assertEqual(
            [s["dsn_range"] for s in retrans],
            [[12192, 14240], [16288, 18336]],
        )
        self.data_ack(14240)
        st = self.tcp_ack("B", st["subflows"]["B"]["send_nxt"])
        st = self.data_ack(st["connection"]["write_nxt"])
        self.assertEqual(st["buffer"]["used"], 0)
        # 归档翻页仍能查到 B 的补发记录（已全部确认）
        r = self.page("B", 1)
        kinds = {(s["seq"], s["kind"]) for s in r.json()["segments"]}
        self.assertTrue(any(k == "retrans" for _, k in kinds))


if __name__ == "__main__":
    unittest.main(verbosity=2)
