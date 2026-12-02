"""FastAPI 演练页后端：MPTCP 双专线发送端。

响应形态：
  - 默认（不带 compact）：与旧版一致，/api/state 与各操作返回完整段表；
  - compact=1：紧凑响应，每路只带一页（<=50 段）段记录与段存储摘要，
    绝不装载完整段表；历史页通过 /api/subflow/{name}/segments 按页翻查；
  - 重连换代或重置后，旧代次页游标失效，带 incarnation 的翻页请求会收到
    409 并提示回到第 1 页。
"""
from __future__ import annotations

import os

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .engine import (
    PAGE_CAP,
    CompactPageError,
    MptcpEngine,
    StaleCursorError,
)

ARCHIVE_DIR = os.environ.get(
    "MPTCP_ARCHIVE_DIR", os.path.join("data", "archive")
)

app = FastAPI(title="MPTCP 双专线发送端演练", version="1.1.0")
engine = MptcpEngine(archive_dir=ARCHIVE_DIR)


class WriteBody(BaseModel):
    size: int = Field(gt=0, le=32 * 1024, description="本次写入字节数")


class TcpAckBody(BaseModel):
    ack_no: int = Field(..., description="该子流 TCP 累积确认序号")


class DataAckBody(BaseModel):
    ack_dsn: int = Field(..., description="连接级 DATA_ACK 数据序号")


class ReconnectBody(BaseModel):
    new_iss: int | None = Field(None, description="可选：新 TCP 初始序号")


def _run(fn, *args):
    try:
        return fn(*args)
    except StaleCursorError as exc:
        # 旧代次页游标已失效（重连换代/重置）
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except CompactPageError as exc:
        # 页码/页大小非法或越界
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except (ValueError, RuntimeError, KeyError) as exc:
        status = 404 if isinstance(exc, KeyError) else 400
        raise HTTPException(status_code=status, detail=str(exc)) from exc


@app.get("/api/state")
def get_state(
    compact: bool = Query(False, description="紧凑响应：只带一页段记录"),
    page: int = Query(1, ge=1, description="紧凑响应页码（从 1 起）"),
    page_size: int = Query(
        PAGE_CAP, ge=1, le=PAGE_CAP,
        description=f"每页段数，上限 {PAGE_CAP}",
    ),
):
    return _run(engine.state, compact, page, page_size)


@app.get("/api/subflow/{name}/segments")
def get_segments(
    name: str,
    page: int = Query(1, ge=1, description="页码（从 1 起，按发送次序）"),
    page_size: int = Query(
        PAGE_CAP, ge=1, le=PAGE_CAP,
        description=f"每页段数，上限 {PAGE_CAP}",
    ),
    incarnation: int | None = Query(
        None, description="客户端持有的代次；与当前不一致则返回 409"
    ),
    epoch: int | None = Query(
        None, description="客户端持有的纪元；重连/重置后变化，不一致返回 409"
    ),
):
    """按发送次序翻查某路本代全部发送记录（含本地归档中的已确认段）。"""
    return _run(engine.flow_page, name.upper(), page, page_size,
                incarnation, epoch)


@app.post("/api/write")
def write_artifact(
    body: WriteBody,
    compact: bool = Query(False),
    page: int = Query(1, ge=1),
    page_size: int = Query(PAGE_CAP, ge=1, le=PAGE_CAP),
):
    return _run(engine.write, body.size, compact, page, page_size)


@app.post("/api/subflow/{name}/disconnect")
def disconnect(
    name: str,
    compact: bool = Query(False),
    page: int = Query(1, ge=1),
    page_size: int = Query(PAGE_CAP, ge=1, le=PAGE_CAP),
):
    return _run(engine.disconnect, name.upper(), compact, page, page_size)


@app.post("/api/subflow/{name}/reconnect")
def reconnect(
    name: str,
    body: ReconnectBody,
    compact: bool = Query(False),
    page: int = Query(1, ge=1),
    page_size: int = Query(PAGE_CAP, ge=1, le=PAGE_CAP),
):
    return _run(engine.reconnect, name.upper(), body.new_iss,
                compact, page, page_size)


@app.post("/api/subflow/{name}/tcp-ack")
def tcp_ack(
    name: str,
    body: TcpAckBody,
    compact: bool = Query(False),
    page: int = Query(1, ge=1),
    page_size: int = Query(PAGE_CAP, ge=1, le=PAGE_CAP),
):
    return _run(engine.tcp_ack, name.upper(), body.ack_no,
                compact, page, page_size)


@app.post("/api/data-ack")
def data_ack(
    body: DataAckBody,
    compact: bool = Query(False),
    page: int = Query(1, ge=1),
    page_size: int = Query(PAGE_CAP, ge=1, le=PAGE_CAP),
):
    return _run(engine.data_ack, body.ack_dsn, compact, page, page_size)


@app.post("/api/reset")
def reset(
    compact: bool = Query(False),
    page: int = Query(1, ge=1),
    page_size: int = Query(PAGE_CAP, ge=1, le=PAGE_CAP),
):
    return _run(engine.reset, compact, page, page_size)


_STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "static")
app.mount("/static", StaticFiles(directory=_STATIC_DIR), name="static")


@app.get("/")
def index():
    return FileResponse(os.path.join(_STATIC_DIR, "index.html"))
