#!/usr/bin/env python3
"""
飞书 MCP HTTP Server（用于 Railway 部署）
通过 SSE 协议为 Claude Cowork 提供飞书数据接入
"""

import os
import json
import uuid
import asyncio
import urllib.request
import urllib.parse
import time
from typing import Optional

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import StreamingResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware

# ──────────────────────────────────────────────
# 配置
# ──────────────────────────────────────────────
FEISHU_APP_ID     = os.environ.get("FEISHU_APP_ID", "")
FEISHU_APP_SECRET = os.environ.get("FEISHU_APP_SECRET", "")
MCP_API_KEY       = os.environ.get("MCP_API_KEY", "")   # 访问保护密钥
BASE_URL          = "https://open.feishu.cn"

app = FastAPI(title="飞书 MCP Server")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def verify_api_key(request: Request):
    """验证请求携带了正确的 API Key"""
    if not MCP_API_KEY:
        return  # 未设置则不校验（开发模式）
    auth = request.headers.get("Authorization", "")
    if auth != f"Bearer {MCP_API_KEY}":
        raise HTTPException(status_code=401, detail="Unauthorized")

# SSE 会话管理
_sessions: dict = {}

# Token 缓存
_token_cache = {"token": None, "expire_at": 0.0}


# ──────────────────────────────────────────────
# 飞书 API 工具函数
# ──────────────────────────────────────────────
def get_access_token() -> str:
    if _token_cache["token"] and time.time() < _token_cache["expire_at"]:
        return _token_cache["token"]
    payload = json.dumps({"app_id": FEISHU_APP_ID, "app_secret": FEISHU_APP_SECRET}).encode()
    req = urllib.request.Request(
        f"{BASE_URL}/open-apis/auth/v3/app_access_token/internal",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read())
    if data.get("code") != 0:
        raise RuntimeError(f"飞书鉴权失败: {data}")
    _token_cache["token"]     = data["app_access_token"]
    _token_cache["expire_at"] = time.time() + data.get("expire", 7200) - 300
    return _token_cache["token"]


def feishu_get(path, params=None):
    url = BASE_URL + path
    if params:
        url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {get_access_token()}"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read())


def feishu_post(path, body):
    req = urllib.request.Request(
        BASE_URL + path,
        data=json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {get_access_token()}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read())


# ──────────────────────────────────────────────
# MCP 工具定义
# ──────────────────────────────────────────────
TOOLS = [
    {
        "name": "feishu_search_docs",
        "description": "在飞书云空间中搜索文档，返回匹配的文件列表（标题、链接、修改时间）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "搜索关键词，例如「周报」「复盘」「项目名称」"},
                "count": {"type": "integer", "description": "返回结果数量，默认10", "default": 10}
            },
            "required": ["query"]
        }
    },
    {
        "name": "feishu_get_doc_content",
        "description": "获取一篇飞书文档（新版文档）的纯文本内容",
        "inputSchema": {
            "type": "object",
            "properties": {
                "doc_token": {"type": "string", "description": "文档 token，从搜索结果或文档 URL 获取"}
            },
            "required": ["doc_token"]
        }
    },
    {
        "name": "feishu_list_recent_files",
        "description": "列出我最近访问/修改过的飞书文件",
        "inputSchema": {
            "type": "object",
            "properties": {
                "count": {"type": "integer", "description": "返回数量，默认20", "default": 20}
            }
        }
    },
    {
        "name": "feishu_list_wiki_spaces",
        "description": "列出我有权访问的飞书知识库空间列表",
        "inputSchema": {"type": "object", "properties": {}}
    },
    {
        "name": "feishu_get_wiki_nodes",
        "description": "获取知识库某个空间下的页面节点列表",
        "inputSchema": {
            "type": "object",
            "properties": {
                "space_id": {"type": "string", "description": "知识库空间 ID"},
                "parent_node_token": {"type": "string", "description": "父节点 token，不填则返回根节点"}
            },
            "required": ["space_id"]
        }
    }
]


def run_tool(name, args):
    try:
        if name == "feishu_search_docs":
            return feishu_post("/open-apis/suite/docs-api/search/object", {
                "search_key": args["query"], "count": min(args.get("count", 10), 50),
                "offset": 0, "owner_open_id": "", "chat_open_id": ""
            })
        elif name == "feishu_get_doc_content":
            return feishu_get(f"/open-apis/docx/v1/documents/{args['doc_token']}/raw_content")
        elif name == "feishu_list_recent_files":
            return feishu_get("/open-apis/drive/v1/files/recent", {"page_size": args.get("count", 20)})
        elif name == "feishu_list_wiki_spaces":
            return feishu_get("/open-apis/wiki/v2/spaces", {"page_size": 50})
        elif name == "feishu_get_wiki_nodes":
            params = {"space_id": args["space_id"], "page_size": 50}
            if args.get("parent_node_token"):
                params["parent_node_token"] = args["parent_node_token"]
            return feishu_get("/open-apis/wiki/v2/spaces/get_node", params)
        else:
            return {"error": f"未知工具: {name}"}
    except Exception as e:
        return {"error": str(e)}


# ──────────────────────────────────────────────
# MCP JSON-RPC 处理
# ──────────────────────────────────────────────
def handle_jsonrpc(req):
    method = req.get("method", "")
    rid    = req.get("id")

    if method == "initialize":
        return {"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "feishu-mcp", "version": "1.0.0"}
        }}
    elif method == "tools/list":
        return {"jsonrpc": "2.0", "id": rid, "result": {"tools": TOOLS}}
    elif method == "tools/call":
        p = req.get("params", {})
        result = run_tool(p.get("name", ""), p.get("arguments", {}))
        return {"jsonrpc": "2.0", "id": rid, "result": {
            "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, indent=2)}]
        }}
    elif method.startswith("notifications/"):
        return None  # 不需要回复
    elif rid is not None:
        return {"jsonrpc": "2.0", "id": rid,
                "error": {"code": -32601, "message": f"Method not found: {method}"}}
    return None


# ──────────────────────────────────────────────
# HTTP 路由
# ──────────────────────────────────────────────
@app.get("/")
async def health():
    return {"status": "ok", "service": "feishu-mcp"}


@app.get("/sse")
async def sse_connect(request: Request):
    """SSE 连接端点 — Claude 通过这里建立长连接"""
    verify_api_key(request)
    session_id = str(uuid.uuid4())
    queue: asyncio.Queue = asyncio.Queue()
    _sessions[session_id] = queue

    host = request.headers.get("x-forwarded-host") or request.headers.get("host", "")
    scheme = request.headers.get("x-forwarded-proto", "https")
    post_url = f"{scheme}://{host}/message?sessionId={session_id}"

    async def stream():
        # 告诉客户端往哪个 URL POST 请求
        yield f"event: endpoint\ndata: {json.dumps(post_url)}\n\n"
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=30)
                    if msg is None:
                        break
                    yield f"data: {json.dumps(msg, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"  # keepalive
        finally:
            _sessions.pop(session_id, None)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.post("/message")
async def handle_message(request: Request, sessionId: str):
    """接收 Claude 发来的 JSON-RPC 请求"""
    verify_api_key(request)
    body = await request.json()
    response = handle_jsonrpc(body)
    if response and sessionId in _sessions:
        await _sessions[sessionId].put(response)
    return JSONResponse({"ok": True})
