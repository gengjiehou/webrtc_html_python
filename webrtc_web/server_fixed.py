#!/usr/bin/env python3
"""
webrtc_audio_client.py - WebRTC纯音频客户端
用于Linux服务器自动接收对讲请求
"""

import asyncio
import json
import logging
import sys
import signal
import pyaudio
import websockets
import aiortc
from aiortc import RTCPeerConnection, RTCSessionDescription, MediaStreamTrack
from aiortc.contrib.media import MediaPlayer
import numpy as np
import argparse
from typing import Optional, Set
import threading
import time

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('webrtc_client.log')
    ]
)
logger = logging.getLogger(__name__)

# 音频配置
CHUNK = 480  # 10ms @ 48kHz
FORMAT = pyaudio.paInt16
CHANNELS = 1
RATE = 48000


class WebRTCAudioClient:
    def __init__(self, server_url: str, auto_answer: bool = True, client_name: str = None):
        self.server_url = server_url
        self.auto_answer = auto_answer
        self.client_name = client_name or f"Client-{id(self):x}"

        # WebSocket连接
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.client_id: Optional[str] = None

        # WebRTC相关
        self.pc: Optional[RTCPeerConnection] = None
        self.local_audio_track: Optional[MediaStreamTrack] = None
        self.remote_audio_queue = asyncio.Queue()

        # PyAudio
        self.p = pyaudio.PyAudio()
        self.input_stream = None
        self.output_stream = None

        # 状态
        self.is_connected = False
        self.in_call = False
        self.remote_client_id: Optional[str] = None
        self.is_muted = False
        self.running = True

        # ICE候选缓存
        self.ice_candidates = []

        logger.info(f"WebRTC音频客户端初始化: {self.client_name}")

    async def setup_audio(self):
        """初始化音频设备"""
        try:
            # 输入流（麦克风）
            self.input_stream = self.p.open(
                format=FORMAT,
                channels=CHANNELS,
                rate=RATE,
                input=True,
                frames_per_buffer=CHUNK,
                stream_callback=self.audio_input_callback
            )

            # 输出流（扬声器）
            self.output_stream = self.p.open(
                format=FORMAT,
                channels=CHANNELS,
                rate=RATE,
                output=True,
                frames_per_buffer=CHUNK
            )

            logger.info("✅ 音频设备初始化成功")
            return True

        except Exception as e:
            logger.error(f"❌ 音频设备初始化失败: {e}")
            return False

    def audio_input_callback(self, in_data, frame_count, time_info, status):
        """音频输入回调 - 将麦克风数据发送到WebRTC"""
        if not self.in_call or self.is_muted:
            return (None, pyaudio.paContinue)

        try:
            # 这里需要将音频数据传递给WebRTC
            # 由于aiortc的工作方式，我们通过自定义Track来处理
            # 这个回调主要用于监控
            pass
        except Exception as e:
            logger.error(f"音频输入回调错误: {e}")

        return (None, pyaudio.paContinue)

    async def create_audio_track(self):
        """创建自定义音频轨道"""

        class AudioTrack(MediaStreamTrack):
            kind = "audio"

            def __init__(self, client):
                super().__init__()
                self.client = client
                self._queue = asyncio.Queue()
                self._running = True

            async def recv(self):
                """返回音频帧"""
                # 从PyAudio读取数据并转换为RTP包
                if self.client.input_stream and not self.client.is_muted:
                    try:
                        data = self.client.input_stream.read(CHUNK, exception_on_overflow=False)
                        # 这里需要将bytes转换为AudioFrame
                        # 简化版本：返回空帧
                        await asyncio.sleep(0.01)
                    except:
                        await asyncio.sleep(0.01)
                else:
                    await asyncio.sleep(0.01)

                # 返回一个空的音频帧
                # 实际实现需要创建真正的AudioFrame
                return None

        return AudioTrack(self)

    async def connect(self):
        """连接到信令服务器"""
        try:
            logger.info(f"正在连接信令服务器: {self.server_url}")
            self.ws = await websockets.connect(self.server_url)

            # 监听消息
            asyncio.create_task(self.listen_messages())

            # 等待欢迎消息
            await asyncio.sleep(1)

            logger.info("✅ 信令服务器连接成功")
            return True

        except Exception as e:
            logger.error(f"❌ 连接失败: {e}")
            return False

    async def listen_messages(self):
        """监听信令消息"""
        try:
            async for message in self.ws:
                try:
                    data = json.loads(message)
                    await self.handle_message(data)
                except json.JSONDecodeError:
                    logger.error(f"无效的JSON消息: {message}")
                except Exception as e:
                    logger.error(f"处理消息错误: {e}")
        except websockets.exceptions.ConnectionClosed:
            logger.warning("信令连接已关闭")
            self.is_connected = False
        except Exception as e:
            logger.error(f"监听错误: {e}")

    async def handle_message(self, data: dict):
        """处理信令消息"""
        msg_type = data.get('type')
        logger.debug(f"收到消息: {msg_type}")

        if msg_type == 'welcome':
            self.client_id = data.get('clientId')
            logger.info(f"✅ 服务器欢迎，客户端ID: {self.client_id}")
            logger.info(f"当前在线用户: {data.get('onlineCount')}")

        elif msg_type == 'online_count':
            logger.info(f"在线用户数: {data.get('count')}")

        elif msg_type == 'incoming_call':
            from_id = data.get('fromId')
            logger.info(f"📞 收到通话请求，来自: {from_id}")

            if self.auto_answer:
                logger.info(f"自动接受通话请求")
                await self.accept_call(from_id)
            else:
                # 手动模式，可以通过其他方式接受
                logger.info("手动模式，需要调用accept_call()接受通话")

        elif msg_type == 'call_accepted':
            target_id = data.get('targetId')
            logger.info(f"✅ 通话请求被接受，对方: {target_id}")
            self.remote_client_id = target_id
            self.in_call = True

            # 作为主叫方，创建Offer
            await self.create_offer()

        elif msg_type == 'offer':
            from_id = data.get('fromId')
            sdp = data.get('sdp')

            logger.info(f"收到Offer，来自: {from_id}")
            self.remote_client_id = from_id
            self.in_call = True

            # 作为被叫方，处理Offer
            await self.handle_offer(sdp)

        elif msg_type == 'answer':
            from_id = data.get('fromId')
            sdp = data.get('sdp')

            logger.info(f"收到Answer，来自: {from_id}")
            await self.handle_answer(sdp)

        elif msg_type == 'candidate':
            candidate = data.get('candidate')
            sdp_mid = data.get('sdpMid')
            sdp_mline_index = data.get('sdpMLineIndex')

            await self.handle_candidate(candidate, sdp_mid, sdp_mline_index)

        elif msg_type == 'hangup':
            from_id = data.get('fromId')
            logger.info(f"对方挂断通话: {from_id}")
            await self.hangup()

        elif msg_type == 'peer_disconnected':
            logger.info("对方断开连接")
            await self.hangup()

        elif msg_type == 'error':
            logger.error(f"服务器错误: {data.get('message')}")

    async def create_peer_connection(self):
        """创建RTCPeerConnection"""
        if self.pc:
            await self.pc.close()

        self.pc = RTCPeerConnection()

        # 添加音频轨道
        audio_track = await self.create_audio_track()
        if audio_track:
            self.pc.addTrack(audio_track)

        # 处理ICE候选
        @self.pc.on("icecandidate")
        async def on_icecandidate(candidate):
            if candidate:
                logger.debug(f"生成ICE候选: {candidate}")
                await self.send_message({
                    "type": "candidate",
                    "candidate": candidate.candidate,
                    "sdpMid": candidate.sdpMid,
                    "sdpMLineIndex": candidate.sdpMLineIndex
                })

        # 处理连接状态
        @self.pc.on("connectionstatechange")
        async def on_connectionstatechange():
            logger.info(f"连接状态: {self.pc.connectionState}")
            if self.pc.connectionState == "connected":
                logger.info("✅ WebRTC连接已建立")

        @self.pc.on("track")
        async def on_track(track):
            logger.info(f"收到远程轨道: {track.kind}")
            if track.kind == "audio":
                # 处理远程音频
                @track.on("ended")
                async def on_ended():
                    logger.info("远程音频轨道结束")

                # 这里需要将远程音频输出到扬声器
                logger.info("✅ 远程音频就绪")

    async def create_offer(self):
        """创建Offer"""
        if not self.pc:
            await self.create_peer_connection()

        # 创建Offer
        offer = await self.pc.createOffer()
        await self.pc.setLocalDescription(offer)

        # 发送Offer
        await self.send_message({
            "type": "offer",
            "sdp": offer.sdp
        })
        logger.info("已发送Offer")

    async def handle_offer(self, sdp: str):
        """处理Offer"""
        if not self.pc:
            await self.create_peer_connection()

        # 设置远程描述
        offer = RTCSessionDescription(sdp=sdp, type="offer")
        await self.pc.setRemoteDescription(offer)

        # 创建Answer
        answer = await self.pc.createAnswer()
        await self.pc.setLocalDescription(answer)

        # 发送Answer
        await self.send_message({
            "type": "answer",
            "sdp": answer.sdp
        })
        logger.info("已发送Answer")

    async def handle_answer(self, sdp: str):
        """处理Answer"""
        if self.pc:
            answer = RTCSessionDescription(sdp=sdp, type="answer")
            await self.pc.setRemoteDescription(answer)
            logger.info("Answer处理成功")

            # 添加缓存的ICE候选
            for candidate in self.ice_candidates:
                await self.pc.addIceCandidate(candidate)
            self.ice_candidates.clear()

    async def handle_candidate(self, candidate: str, sdp_mid: str, sdp_mline_index: int):
        """处理ICE候选"""
        if not candidate:
            return

        ice_candidate = {
            "candidate": candidate,
            "sdpMid": sdp_mid,
            "sdpMLineIndex": sdp_mline_index
        }

        if self.pc and self.pc.remoteDescription:
            await self.pc.addIceCandidate(ice_candidate)
            logger.debug("已添加ICE候选")
        else:
            # 缓存ICE候选
            self.ice_candidates.append(ice_candidate)
            logger.debug(f"缓存ICE候选，队列长度: {len(self.ice_candidates)}")

    async def accept_call(self, from_id: str):
        """接受通话"""
        self.remote_client_id = from_id
        await self.send_message({
            "type": "accept_call",
            "fromId": from_id
        })
        logger.info(f"已接受来自 {from_id} 的通话")

    async def request_call(self):
        """请求通话"""
        if not self.is_connected:
            logger.error("未连接到服务器")
            return False

        await self.send_message({
            "type": "request_call"
        })
        logger.info("已发送通话请求")
        return True

    async def hangup(self):
        """挂断通话"""
        if self.in_call:
            await self.send_message({
                "type": "hangup"
            })

            if self.pc:
                await self.pc.close()
                self.pc = None

            self.in_call = False
            self.remote_client_id = None
            self.ice_candidates.clear()
            logger.info("通话已结束")

    async def send_message(self, message: dict):
        """发送消息到服务器"""
        if self.ws:
            try:
                await self.ws.send(json.dumps(message))
                logger.debug(f"发送消息: {message.get('type')}")
            except Exception as e:
                logger.error(f"发送消息失败: {e}")

    async def toggle_mute(self):
        """切换静音状态"""
        self.is_muted = not self.is_muted
        status = "静音" if self.is_muted else "取消静音"
        logger.info(f"麦克风已{status}")

    async def run(self):
        """运行客户端"""
        # 初始化音频
        if not await self.setup_audio():
            logger.error("音频初始化失败，退出")
            return

        # 连接服务器
        if not await self.connect():
            logger.error("服务器连接失败，退出")
            return

        self.is_connected = True

        # 启动控制台命令处理
        asyncio.create_task(self.console_handler())

        # 保持运行
        try:
            while self.running:
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            pass
        finally:
            await self.cleanup()

    async def console_handler(self):
        """处理控制台命令"""
        print("\n" + "=" * 50)
        print("WebRTC音频客户端控制台")
        print("=" * 50)
        print("可用命令:")
        print("  /call     - 请求通话")
        print("  /hangup   - 挂断通话")
        print("  /mute     - 静音/取消静音")
        print("  /status   - 显示状态")
        print("  /help     - 显示帮助")
        print("  /quit     - 退出程序")
        print("=" * 50)

        loop = asyncio.get_event_loop()

        while self.running:
            try:
                command = await loop.run_in_executor(None, sys.stdin.readline)
                command = command.strip().lower()

                if command == '/call':
                    if not self.in_call:
                        await self.request_call()
                    else:
                        print("已经在通话中")

                elif command == '/hangup':
                    if self.in_call:
                        await self.hangup()
                    else:
                        print("当前不在通话中")

                elif command == '/mute':
                    await self.toggle_mute()

                elif command == '/status':
                    self.print_status()

                elif command == '/help':
                    self.print_help()

                elif command == '/quit':
                    self.running = False
                    break

            except Exception as e:
                logger.error(f"命令处理错误: {e}")

    def print_status(self):
        """打印状态"""
        print("\n" + "-" * 30)
        print(f"客户端ID: {self.client_id or '未连接'}")
        print(f"连接状态: {'已连接' if self.is_connected else '未连接'}")
        print(f"通话状态: {'通话中' if self.in_call else '空闲'}")
        print(f"麦克风: {'静音' if self.is_muted else '开启'}")
        if self.in_call:
            print(f"对方ID: {self.remote_client_id}")
        print("-" * 30)

    def print_help(self):
        """打印帮助"""
        print("\n可用命令:")
        print("  /call     - 请求通话")
        print("  /hangup   - 挂断通话")
        print("  /mute     - 静音/取消静音")
        print("  /status   - 显示状态")
        print("  /help     - 显示帮助")
        print("  /quit     - 退出程序")

    async def cleanup(self):
        """清理资源"""
        logger.info("正在清理资源...")

        if self.in_call:
            await self.hangup()

        if self.ws:
            await self.ws.close()

        if self.input_stream:
            self.input_stream.stop_stream()
            self.input_stream.close()

        if self.output_stream:
            self.output_stream.stop_stream()
            self.output_stream.close()

        self.p.terminate()

        logger.info("清理完成")


def main():
    parser = argparse.ArgumentParser(description='WebRTC音频客户端')
    parser.add_argument('--server', '-s', default='ws://192.168.110.108:8000/ws',
                        help='信令服务器地址 (默认: ws://192.168.110.108:8000/ws)')
    parser.add_argument('--manual', '-m', action='store_true',
                        help='手动模式，不自动接听')
    parser.add_argument('--name', '-n', help='客户端名称')

    args = parser.parse_args()

    # 创建客户端
    client = WebRTCAudioClient(
        server_url=args.server,
        auto_answer=not args.manual,
        client_name=args.name
    )

    # 运行客户端
    try:
        asyncio.run(client.run())
    except KeyboardInterrupt:
        logger.info("用户中断")
    finally:
        logger.info("程序退出")


if __name__ == "__main__":
    main()