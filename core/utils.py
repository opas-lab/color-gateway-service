import asyncio
import json
import logging
import aiohttp
import websockets
from config import CFG
from fastapi import Request, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse, Response
from http import HTTPStatus
from starlette.websockets import WebSocketState
from typing import AsyncGenerator
from websockets.exceptions import ConnectionClosed

logger = logging.getLogger(__name__)


async def get_request_body(request: Request) -> bytes:
    """通用方法获取请求体，兼容不同版本"""
    # 尝试异步获取请求体
    try:
        return await request.body()
    except:
        #  fallback: 检查是否有已缓存的请求体
        if hasattr(request, "_body") and request._body is not None:
            return request._body
        return b""


async def forward_request_async(
    base_url: str, path: str, body: bytes, request: Request
) -> Response:
    """修复会话关闭问题，仅a2a请求使用流式转发"""
    # 1. 构建完整路径并判断是否为a2a请求
    query_params = request.query_params
    query_str = str(query_params) if query_params else ""
    full_path = f"/{path}" if path else ""
    url = f"{base_url}{full_path}"
    if query_str:
        url += f"?{query_str}"
    is_a2a_request = "/a2a/" in full_path
    if is_a2a_request:
        body_json = json.loads(body)
        if body_json.get("method", "") != "message/stream":
            is_a2a_request = False

    # 2. 准备请求数据
    method = request.method
    headers = dict(request.headers)
    headers.pop("host", None)
    server_info = request.scope.get("server")
    if not server_info or len(server_info) < 2:
        raise ValueError(f"Unknown Port:{server_info}")
    # 传递动态获取的网关端口
    headers["X-Gateway-Port"] = str(server_info[1])

    # 3. 仅为a2a请求定义流式生成器（内部创建会话）
    async def stream_generator() -> AsyncGenerator[bytes, None]:
        # 在生成器内部创建并管理会话，避免外部提前关闭
        async with aiohttp.ClientSession() as session:
            async with session.request(
                method=method,
                url=url,
                headers=headers,
                data=body,
                allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=CFG.api.timeout),
            ) as response:
                if response.status != 200:
                    raise HTTPException(
                        status_code=response.status,
                        detail=f"上游服务错误: {await response.text()}"
                    )
                try:
                    async for chunk in response.content.iter_chunked(1024):
                        if chunk:
                            yield chunk
                except Exception as e:
                    logger.warning(f"Streaming output error: {str(e)}")

    # 4. 分支处理：a2a请求用流式转发，其他请求正常处理
    if is_a2a_request:
        # a2a请求：使用内部创建会话的生成器
        return StreamingResponse(
            stream_generator(),  # 不再传入外部session
            media_type="text/event-stream",
            status_code=200
        )
        
    async with aiohttp.ClientSession() as session:
        try:
            async with session.request(
                method=method,
                url=url,
                headers=headers,
                data=body,
                allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=CFG.api.timeout),
            ) as response:
                content = await response.read()
                return Response(
                    content=content,
                    status_code=response.status,
                    headers=dict(response.headers),
                    media_type=response.headers.get("content-type"),
                )
        except asyncio.TimeoutError:
            raise HTTPException(
                status_code=HTTPStatus.GATEWAY_TIMEOUT,
                detail=HTTPStatus.GATEWAY_TIMEOUT.phrase
            )
        except aiohttp.ClientError as e:
            raise HTTPException(
                status_code=HTTPStatus.BAD_GATEWAY,
                detail=f"{HTTPStatus.BAD_GATEWAY.phrase}: {str(e)}"
            )


async def forward_websocket(websocket: WebSocket, path: str):
    # 接受客户端的WebSocket连接
    await websocket.accept()

    # 构建目标服务的WebSocket URL
    # 替换HTTP协议为WS协议
    target_base = CFG.social.api_base.replace("http://", "ws://").replace(
        "https://", "wss://"
    )
    target_uri = f"{target_base}/{path}"

    # 连接到目标服务的WebSocket
    async with websockets.connect(target_uri) as target_ws:
        try:
            # 创建双向消息转发任务
            async def forward_client_to_target():
                try:  # 任务内部的异常捕获
                    while True:
                        if websocket.client_state != WebSocketState.CONNECTED:
                            break
                        # 从客户端接收消息
                        data = await websocket.receive_text()
                        # 转发到目标服务
                        await target_ws.send(data)
                except (WebSocketDisconnect, ConnectionClosed):
                    pass
                except Exception as e:  # 捕获其他未预期异常
                    logger.error(f"客户端到目标服务的转发任务异常: {str(e)}")

            async def forward_target_to_client():
                try:  # 任务内部的异常捕获
                    while True:
                        if websocket.client_state != WebSocketState.CONNECTED:
                            break
                        # 从目标服务接收消息
                        data = await target_ws.recv()
                        # 转发到客户端
                        await websocket.send_text(data)
                except (WebSocketDisconnect, ConnectionClosed):
                    pass
                except Exception as e:  # 捕获其他未预期异常
                    logger.error(f"目标服务到客户端的转发任务异常: {str(e)}")

            # 同时运行两个转发任务
            client_to_target_task = asyncio.create_task(forward_client_to_target())
            target_to_client_task = asyncio.create_task(forward_target_to_client())

            # 等待任一任务完成
            done, pending = await asyncio.wait(
                [client_to_target_task, target_to_client_task],
                return_when=asyncio.FIRST_COMPLETED,
            )

            # 取消剩余任务
            for task in pending:
                task.cancel()

        except (WebSocketDisconnect, websockets.exceptions.ConnectionClosed):
            logger.error("WebSocket连接已关闭")
        finally:
            # 确保连接关闭
            if websocket.client_state == WebSocketState.CONNECTED:
                await websocket.close()
