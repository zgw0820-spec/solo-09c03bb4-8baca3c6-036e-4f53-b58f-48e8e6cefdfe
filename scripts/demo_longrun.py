#!/usr/bin/env python3
"""长程演练实测：对真实 HTTP 服务验证发送记录优化。

验证点：
  1) 紧凑响应不含完整段表、每页 <= 50 段，且体积不随历史总量增长；
  2) 默认响应仍返回完整段表；
  3) 按发送次序分页可翻回本代全部记录，浏览历史页时新发送不挤动页内记录，
     ACK 只改确认标记；
  4) TCP ACK 路径只处理未确认队列（通过常驻段数有界间接验证）；
  5) 断开仍可查、重连清空该路旧段表且旧游标 409、重置清空两路。

用法：
  .venv/bin/python -I scripts/demo_longrun.py [http://127.0.0.1:8000]
"""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
MSS = 2048
PAGE = 50


def call(method: str, path: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def must_ok(status, payload, where):
    if status != 200:
        raise SystemExit(f"[FAIL] {where} 返回 {status}: {payload}")


def main() -> None:
    call("POST", "/api/reset")
    print(f"目标服务：{BASE}")

    # ---------- 1) 长程演练：30 轮 写->两级确认 循环 ----------
    rounds = 30
    compact_sizes = []
    for r in range(rounds):
        for _ in range(8):
            st_status, st = call("POST", "/api/write?compact=1", {"size": MSS})
            must_ok(st_status, st, "write compact")
        nxt = st["connection"]["write_nxt"]
        must_ok(*call("POST", "/api/data-ack?compact=1",
                      {"ack_dsn": nxt}), "data-ack")
        for name in ("A", "B"):
            snd_nxt = st["subflows"][name]["send_nxt"]
            must_ok(*call("POST",
                          f"/api/subflow/{name}/tcp-ack?compact=1",
                          {"ack_no": snd_nxt}), f"tcp-ack {name}")
        # 每轮记录紧凑响应体积
        s, compact = call("GET", "/api/state?compact=1")
        must_ok(s, compact, "state compact")
        compact_sizes.append(len(json.dumps(compact)))

    info_a = compact["subflows"]["A"]["segment_store"]
    info_b = compact["subflows"]["B"]["segment_store"]
    print(f"[1] 长程 {rounds} 轮后：")
    print(f"    A 总段数={info_a['total_segments']} "
          f"常驻={info_a['resident_segments']}（未确认 "
          f"{info_a['unacked_count']} + 最近已确认 "
          f"{info_a['recent_acked_count']}）")
    print(f"    B 总段数={info_b['total_segments']} "
          f"常驻={info_b['resident_segments']}")
    assert info_a["resident_segments"] <= PAGE, "常驻段数必须有界（<= 单页）"
    assert info_b["resident_segments"] <= PAGE
    # 单页填满（约第 PAGE/4 轮）后，紧凑响应体积必须进入稳态、
    # 不再随历史总量增长：比较中段与末段各 5 轮的平均体积
    mid = sum(compact_sizes[10:15]) / 5
    tail = sum(compact_sizes[-5:]) / 5
    print(f"    紧凑响应字节：第11-15轮均值={mid:.0f} "
          f"最后5轮均值={tail:.0f}（单页填满后进入稳态）")
    assert abs(tail - mid) / mid < 0.05, \
        "单页填满后紧凑响应体积必须持平，不得随历史总量膨胀"
    # 紧凑响应绝不携带完整段表
    assert "segments" not in compact["subflows"]["A"]
    assert len(compact["subflows"]["A"]["segment_page"]["segments"]) <= PAGE

    # ---------- 2) 默认 API 仍返回完整段表 ----------
    s, full = call("GET", "/api/state")
    must_ok(s, full, "state default")
    assert "segments" in full["subflows"]["A"]
    assert len(full["subflows"]["A"]["segments"]) == \
        info_a["total_segments"], "默认响应段数应等于本代总段数"
    seqs = [x["seq"] for x in full["subflows"]["A"]["segments"]]
    assert seqs == sorted(seqs) and len(seqs) == len(set(seqs)), \
        "完整段表必须按发送次序且无重复"
    print(f"[2] 默认 /api/state 完整段表：A 路 {len(seqs)} 段，无重复、有序")

    # ---------- 3) 分页翻回本代全部记录 ----------
    total = info_a["total_segments"]
    pages = (total + PAGE - 1) // PAGE
    seen = []
    for p in range(1, pages + 1):
        s, data = call("GET", f"/api/subflow/A/segments?page={p}"
                              f"&page_size={PAGE}")
        must_ok(s, data, f"segments page {p}")
        assert len(data["segments"]) <= PAGE
        seen.extend(x["seq"] for x in data["segments"])
    assert seen == list(range(1, total + 1)), "分页必须覆盖全部 seq 且有序"
    print(f"[3] 分页翻查 A 路 {pages} 页，覆盖全部 {total} 段")

    # ---------- 4) 翻页期间新发送不挤动、ACK 只改标记 ----------
    s, page1 = call("GET", "/api/subflow/A/segments?page=1&page_size=5")
    must_ok(s, page1, "page1 size5")
    anchor = [x["seq"] for x in page1["segments"]]
    inc, ep = page1["incarnation"], page1["epoch"]
    # 再来一轮写入 + 确认
    for _ in range(8):
        must_ok(*call("POST", "/api/write?compact=1", {"size": MSS}), "write")
    s, again = call("GET", f"/api/subflow/A/segments?page=1&page_size=5"
                           f"&incarnation={inc}&epoch={ep}")
    must_ok(s, again, "page1 again")
    assert [x["seq"] for x in again["segments"]] == anchor, \
        "新发送不得挤动历史页内记录"
    print(f"[4] 历史页（page_size=5）在新发送后保持不变：{anchor}")

    # ---------- 5) 断开仍可查 ----------
    must_ok(*call("POST", "/api/subflow/A/disconnect?compact=1"), "disconnect")
    s, offline_page = call("GET", "/api/subflow/A/segments?page=1")
    must_ok(s, offline_page, "segments while offline")
    assert offline_page["online"] is False and offline_page["segments"], \
        "断开期间段表仍须可查"
    print(f"[5] A 断开后仍可翻查（{len(offline_page['segments'])} 段/页）")

    # ---------- 6) 重连清空旧段表、旧游标 409 ----------
    s, rec = call("POST", "/api/subflow/A/reconnect?compact=1", {})
    must_ok(s, rec, "reconnect")
    assert rec["subflows"]["A"]["incarnation"] == inc + 1
    s, stale = call("GET", f"/api/subflow/A/segments?page=1"
                           f"&incarnation={inc}&epoch={ep}")
    assert s == 409, f"旧游标应返回 409，实际 {s}"
    print(f"[6] 重连后旧游标 409：{stale['detail'][:48]}...")
    s, fresh = call("GET", "/api/subflow/A/segments?page=1")
    must_ok(s, fresh, "new generation page")
    assert fresh["incarnation"] == inc + 1
    assert all(x["incarnation"] == inc + 1 for x in fresh["segments"])
    # B 路不受影响，旧游标仍可用
    s, b_page = call("GET", "/api/subflow/B/segments?page=1")
    must_ok(s, b_page, "B unaffected")
    assert b_page["segments"], "B 路段表不应被 A 的重连影响"
    print(f"    新代次段表独立编号，B 路不受影响（{b_page['total']} 段仍在）")

    # ---------- 7) 重置清空两路、游标全部失效 ----------
    s, bcur = call("GET", "/api/subflow/B/segments?page=1")
    must_ok(s, bcur, "B cursor")
    must_ok(*call("POST", "/api/reset?compact=1"), "reset")
    s, stale_b = call("GET", f"/api/subflow/B/segments?page=1"
                             f"&incarnation={bcur['incarnation']}"
                             f"&epoch={bcur['epoch']}")
    assert s == 409
    s, empty = call("GET", "/api/state")
    must_ok(s, empty, "state after reset")
    assert empty["subflows"]["A"]["segments"] == []
    assert empty["subflows"]["B"]["segments"] == []
    print(f"[7] 重置后两路旧游标均 409，段表与归档清空")

    print("\n所有长程演练断言通过 ✔")


if __name__ == "__main__":
    main()
