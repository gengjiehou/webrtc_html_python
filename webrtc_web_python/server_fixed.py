# server_fixed.py - 支持音频转发
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from typing import Dict
import json
import logging
import asyncio
from uuid import uuid4

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="WebRTC 对讲服务")


class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}
        self.pairs: Dict[str, str] = {}

    async def connect(self, websocket: WebSocket) -> str:
        await websocket.accept()
        client_id = str(uuid4())[:8]
        self.active_connections[client_id] = websocket
        logger.info(f"✅ 客户端 {client_id} 已连接，当前在线: {len(self.active_connections)}")
        return client_id

    def disconnect(self, client_id: str):
        if client_id in self.active_connections:
            target_id = self.pairs.get(client_id)
            if target_id:
                self.pairs.pop(target_id, None)
            self.pairs.pop(client_id, None)
            del self.active_connections[client_id]
            logger.info(f"🔌 客户端 {client_id} 已断开，当前在线: {len(self.active_connections)}")

    async def send_personal_message(self, client_id: str, message: dict):
        if client_id in self.active_connections:
            try:
                await self.active_connections[client_id].send_text(json.dumps(message))
            except Exception as e:
                logger.error(f"发送消息给 {client_id} 失败: {e}")

    def get_pair(self, client_id: str) -> str:
        return self.pairs.get(client_id)

    def set_pair(self, client1: str, client2: str):
        self.pairs[client1] = client2
        self.pairs[client2] = client1
        logger.info(f"📞 创建通话对: {client1} <-> {client2}")


manager = ConnectionManager()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    client_id = await manager.connect(websocket)

    try:
        # 发送欢迎消息
        await manager.send_personal_message(client_id, {
            "type": "welcome",
            "clientId": client_id,
            "message": "连接成功",
            "onlineCount": len(manager.active_connections)
        })

        # 广播在线用户数
        for cid in manager.active_connections:
            if cid != client_id:
                await manager.send_personal_message(cid, {
                    "type": "online_count",
                    "count": len(manager.active_connections)
                })

        while True:
            message = await websocket.receive_text()
            data = json.loads(message)
            msg_type = data.get("type")

            logger.info(f"📨 收到 {client_id} 信令: {msg_type}")

            if msg_type == "request_call":
                # 请求通话
                online_clients = [cid for cid in manager.active_connections.keys() if cid != client_id]
                if online_clients:
                    target_id = online_clients[0]
                    manager.set_pair(client_id, target_id)

                    # 通知主叫方
                    await manager.send_personal_message(client_id, {
                        "type": "call_accepted",
                        "targetId": target_id
                    })

                    # 通知被叫方
                    await manager.send_personal_message(target_id, {
                        "type": "incoming_call",
                        "fromId": client_id
                    })
                    logger.info(f"📞 建立通话: {client_id} -> {target_id}")
                else:
                    await manager.send_personal_message(client_id, {
                        "type": "error",
                        "message": "没有其他在线用户"
                    })

            elif msg_type == "accept_call":
                # 接受通话
                from_id = data.get("fromId")
                if from_id and from_id in manager.active_connections:
                    manager.set_pair(client_id, from_id)

                    # 通知双方通话开始
                    await manager.send_personal_message(from_id, {
                        "type": "call_start",
                        "fromId": client_id
                    })
                    await manager.send_personal_message(client_id, {
                        "type": "call_start",
                        "fromId": from_id
                    })
                    logger.info(f"✅ 通话开始: {from_id} <-> {client_id}")

            elif msg_type == "audio_data":
                # 转发音频数据给通话对方
                target_id = manager.get_pair(client_id)
                if target_id:
                    await manager.send_personal_message(target_id, {
                        "type": "audio_data",
                        "data": data["data"]
                    })

            elif msg_type == "hangup":
                # 结束通话
                target_id = manager.get_pair(client_id)
                if target_id:
                    await manager.send_personal_message(target_id, {
                        "type": "hangup"
                    })
                    manager.pairs.pop(target_id, None)
                    manager.pairs.pop(client_id, None)
                    logger.info(f"📴 通话结束: {client_id} 挂断")

    except WebSocketDisconnect:
        target_id = manager.get_pair(client_id)
        manager.disconnect(client_id)

        if target_id and target_id in manager.active_connections:
            await manager.send_personal_message(target_id, {
                "type": "peer_disconnected"
            })

        # 广播在线用户数
        for cid in manager.active_connections:
            await manager.send_personal_message(cid, {
                "type": "online_count",
                "count": len(manager.active_connections)
            })

    except Exception as e:
        logger.error(f"❌ 错误: {e}")
        manager.disconnect(client_id)


@app.get("/")
async def get_index():
    """提供Web客户端页面"""
    with open("index.html", "r", encoding="utf-8") as f:
        html_content = f.read()
    return HTMLResponse(content=html_content)


@app.get("/health")
async def health_check():
    return JSONResponse({
        "status": "ok",
        "online_count": len(manager.active_connections),
        "active_calls": len(manager.pairs) // 2
    })


if __name__ == "__main__":
    import uvicorn

    print("🚀 WebRTC 对讲服务启动中...")
    print("📡 信令服务器: ws://你的IP:8000/ws")
    print("🌐 Web界面: http://你的IP:8000")
    uvicorn.run("server_fixed:app", host="0.0.0.0", port=8000, reload=True)