import logging
import socket
from config import CFG
from core import forward_request_async
from core import get_request_body, forward_websocket
from fastapi import (
    FastAPI,
    Request,
    WebSocket,
)


# 配置日志
level = CFG.log.level.upper() if isinstance(
    CFG.log.level, str) else CFG.log.level
logging.basicConfig(level=level)
logger = logging.getLogger(__name__)

# 创建FastAPI应用实例
app = FastAPI(
    title="Gateway Service",
    root_path=CFG.api.root_path,
    docs_url=CFG.api.docs_url,
    redoc_url=CFG.api.redoc_url,
)


def create_route_handler(base_url: str, preserve_prefix: str = ""):
    """
    创建路由处理器，支持保留特定前缀

    :param base_url: 目标服务基础URL
    :param preserve_prefix: 需要保留的路径前缀（如"/api"）
    """
    async def handler(path: str = "", request: Request = None):
        # 构建完整路径：保留前缀 + 实际路径（处理path为空的情况）
        full_path = f"{preserve_prefix}/{path}" if path else preserve_prefix
        # 转发到目标服务，使用完整路径
        return await forward_request_async(
            base_url, full_path, await get_request_body(request), request
        )
    return handler


def get_local_ip():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))  # 借助公共DNS获取网卡IP
            return s.getsockname()[0]
    except Exception as e:
        raise ValueError(f"Invalid IP, Error: {str(e)}")


if "localhost" in CFG.assistant.api_base:
    CFG.assistant.api_base = CFG.assistant.api_base.replace(
        "localhost", get_local_ip())
elif "127.0.0.1" in CFG.assistant.api_base:
    CFG.assistant.api_base = CFG.assistant.api_base.replace(
        "127.0.0.1", get_local_ip())

# 1. 匹配所有/api开头的路径，转发时保留/api前缀
app.api_route(
    "/api/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
    summary="Assistant Service (API前缀)",
    tags=["API路由"],
)(create_route_handler(
    CFG.assistant.api_base,
    preserve_prefix="api"  # 关键：指定需要保留的前缀
))

# 2. 匹配/openapi.json，直接转发（本身不含/api前缀，无需特殊处理）
app.api_route(
    "/openapi.json",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
    summary="Assistant Service (OpenAPI)",
    tags=["API路由"],
)(create_route_handler(CFG.assistant.api_base))

# 3. 匹配/docs开头的路径，转发时保留/docs前缀（如果目标服务需要）
app.api_route(
    "/docs/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
    summary="Assistant Service (Docs前缀)",
    tags=["API路由"],
)(create_route_handler(
    CFG.assistant.api_base,
    preserve_prefix="docs"  # 保留/docs前缀
))

# Store Service路由
app.api_route(
    "/store/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
    summary="Store Service",
    tags=["API路由"],
)(create_route_handler(
    CFG.store.api_base,
    preserve_prefix="store"
))

# Social Service路由
app.api_route(
    "/social/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
    summary="Social Service",
    tags=["API路由"],
)(create_route_handler(
    CFG.social.api_base,
    preserve_prefix="social"
))


@app.websocket("/social/{path:path}")
async def route_websocket(websocket: WebSocket, path: str):
    await forward_websocket(websocket, path)


# 启动FastAPI应用
if __name__ == "__main__":
    import uvicorn

    config = uvicorn.Config(app, host="0.0.0.0",
                            port=5000, log_level=CFG.log.level)
    server = uvicorn.Server(config)
    server.run()
