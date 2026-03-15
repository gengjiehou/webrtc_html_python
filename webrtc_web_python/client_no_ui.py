#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WebRTC 对讲 - B用户自动接听 (无界面版本)
适用于开发板/服务器后台运行
"""

import asyncio
import websockets
import json
import pyaudio
import queue
import time
import signal
import sys
import base64
import threading
import logging
from datetime import datetime

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger(__name__)


class WebRTC_BUser_NoGUI:
    def __init__(self, server_url="ws://192.168.1.8:8000/ws"):
        # 状态变量
        self.server_url = server_url
        self.websocket = None
        self.is_audio_muted = False
        self.call_in_progress = False
        self.my_client_id = None
        self.remote_client_id = None
        self.connected = False
        self.should_reconnect = True
        self.running = True

        # 音频相关
        self.audio = pyaudio.PyAudio()
        self.input_stream = None
        self.output_stream = None
        self.audio_thread = None

        # 音频格式
        self.format = pyaudio.paInt16
        self.channels = 1
        self.rate = 48000
        self.chunk = 960  # 20ms @ 48kHz

        # 音频队列
        self.audio_send_queue = queue.Queue(maxsize=100)
        self.audio_recv_queue = queue.Queue(maxsize=100)

        # 事件循环
        self.loop = None
        self.threads = []

        # 统计信息
        self.stats = {
            'audio_read': 0,
            'audio_sent': 0,
            'audio_played': 0,
            'errors': 0,
            'start_time': time.time()
        }

    def log(self, msg, level="info"):
        """日志输出"""
        if level == "info":
            logger.info(msg)
        elif level == "error":
            logger.error(msg)
        elif level == "warning":
            logger.warning(msg)

    def init_audio(self):
        """初始化音频设备"""
        try:
            self.log("🎤 初始化音频设备...")

            # 打开输入流（麦克风）
            self.input_stream = self.audio.open(
                format=self.format,
                channels=self.channels,
                rate=self.rate,
                input=True,
                frames_per_buffer=self.chunk
            )
            self.log(f"✅ 麦克风打开成功: {self.channels}通道, {self.rate}Hz")

            # 打开输出流（扬声器/耳机）
            self.output_stream = self.audio.open(
                format=self.format,
                channels=self.channels,
                rate=self.rate,
                output=True,
                frames_per_buffer=self.chunk
            )
            self.log("✅ 扬声器打开成功")

            return True

        except Exception as e:
            self.log(f"❌ 音频设备初始化失败: {e}", "error")
            return False

    async def audio_sender(self):
        """发送音频数据协程"""
        self.log("📤 音频发送协程启动")
        send_count = 0
        error_count = 0

        while self.running and self.connected:
            try:
                if (not self.audio_send_queue.empty() and
                        not self.is_audio_muted and
                        self.call_in_progress):

                    audio_data = self.audio_send_queue.get_nowait()
                    base64_data = base64.b64encode(audio_data).decode('utf-8')

                    await self.websocket.send(json.dumps({
                        'type': 'audio_data',
                        'data': base64_data
                    }))

                    send_count += 1
                    if send_count % 100 == 0:
                        self.log(f"📤 已发送 {send_count} 帧音频")
                        self.stats['audio_sent'] = send_count

                else:
                    await asyncio.sleep(0.01)

            except websockets.exceptions.ConnectionClosed:
                self.log("❌ 音频发送连接关闭", "error")
                break
            except Exception as e:
                error_count += 1
                if error_count % 10 == 1:
                    self.log(f"⚠️ 音频发送错误: {e}", "warning")
                await asyncio.sleep(0.1)

    def audio_processing(self):
        """音频处理线程"""
        self.log("🎵 音频处理线程启动")
        read_count = 0
        play_count = 0
        error_count = 0

        while self.running and self.call_in_progress:
            try:
                # 读取麦克风音频
                if self.input_stream and not self.is_audio_muted:
                    try:
                        data = self.input_stream.read(self.chunk, exception_on_overflow=False)

                        if not self.audio_send_queue.full():
                            self.audio_send_queue.put(data)
                            read_count += 1

                            if read_count % 100 == 0:
                                self.log(f"🎤 读取麦克风 {read_count} 帧")
                                self.stats['audio_read'] = read_count
                    except Exception as e:
                        error_count += 1
                        if error_count % 10 == 1:
                            self.log(f"⚠️ 音频读取错误: {e}", "warning")

                # 播放接收到的音频
                if self.output_stream and not self.audio_recv_queue.empty():
                    try:
                        audio_data = self.audio_recv_queue.get_nowait()
                        self.output_stream.write(audio_data)
                        play_count += 1

                        if play_count % 100 == 0:
                            self.log(f"🔊 播放音频 {play_count} 帧")
                            self.stats['audio_played'] = play_count
                    except Exception as e:
                        self.log(f"⚠️ 音频播放错误: {e}", "warning")

            except Exception as e:
                self.log(f"❌ 音频处理错误: {e}", "error")
                break

            time.sleep(0.005)

        self.log(f"📊 音频处理线程结束，读取: {read_count}，播放: {play_count}")

    async def handle_message(self, message):
        """处理接收到的消息"""
        try:
            data = json.loads(message)
            self.log(f"📨 收到消息: {data['type']}")

            if data['type'] == 'welcome':
                self.my_client_id = data['clientId']
                self.log(f"🆔 B用户ID: {self.my_client_id}")
                self.log(f"👥 当前在线: {data['onlineCount']}")

            elif data['type'] == 'online_count':
                self.log(f"👥 在线用户: {data['count']}")

            elif data['type'] == 'incoming_call':
                self.log(f"📞 收到A用户 {data['fromId']} 的通话请求")
                self.log("🤖 自动接受通话请求")

                self.remote_client_id = data['fromId']

                # 发送接受通话
                if self.websocket:
                    await self.websocket.send(json.dumps({
                        'type': 'accept_call',
                        'fromId': data['fromId']
                    }))

            elif data['type'] == 'call_start':
                self.log("✅ 通话开始")
                self.call_in_progress = True

                # 启动音频处理线程
                self.audio_thread = threading.Thread(target=self.audio_processing, daemon=True)
                self.audio_thread.start()
                self.threads.append(self.audio_thread)

                self.log("🎵 音频处理已启动")

            elif data['type'] == 'audio_data':
                # 接收音频数据
                try:
                    audio_data = base64.b64decode(data['data'])
                    self.audio_recv_queue.put(audio_data)
                except Exception as e:
                    self.log(f"⚠️ 音频解码错误: {e}", "warning")

            elif data['type'] == 'hangup' or data['type'] == 'peer_disconnected':
                self.log("👋 对方挂断")
                await self.end_call()
                self.log("⏳ 等待A用户呼叫...")

        except Exception as e:
            self.log(f"❌ 消息处理错误: {e}", "error")

    async def websocket_client(self):
        """WebSocket客户端主循环"""
        while self.should_reconnect and self.running:
            try:
                self.log(f"🔌 连接服务器: {self.server_url}")
                async with websockets.connect(self.server_url) as websocket:
                    self.websocket = websocket
                    self.connected = True

                    self.log("✅ 信令服务器已连接")
                    self.log("⏳ 等待A用户呼叫...")

                    # 启动音频发送任务
                    send_task = asyncio.create_task(self.audio_sender())

                    # 接收消息
                    async for message in websocket:
                        await self.handle_message(message)

            except websockets.exceptions.ConnectionClosed:
                self.log("🔌 WebSocket连接关闭")
                if self.should_reconnect:
                    self.log("🔄 5秒后自动重连...")
            except Exception as e:
                self.log(f"❌ WebSocket错误: {e}", "error")
                if self.should_reconnect:
                    self.log("🔄 5秒后自动重连...")

            self.connected = False
            self.websocket = None
            self.call_in_progress = False

            if self.should_reconnect and self.running:
                await asyncio.sleep(5)

    async def end_call(self):
        """结束通话"""
        self.call_in_progress = False

        # 清空队列
        while not self.audio_send_queue.empty():
            try:
                self.audio_send_queue.get_nowait()
            except:
                pass

        while not self.audio_recv_queue.empty():
            try:
                self.audio_recv_queue.get_nowait()
            except:
                pass

        # 重置静音状态
        self.is_audio_muted = False

        self.log("📞 通话已结束")

    def toggle_mute(self):
        """切换静音（可以通过信号或外部命令调用）"""
        self.is_audio_muted = not self.is_audio_muted
        status = "静音" if self.is_audio_muted else "取消静音"
        self.log(f"🔇 麦克风已{status}")

    def print_stats(self):
        """打印统计信息"""
        uptime = int(time.time() - self.stats['start_time'])
        self.log(f"📊 统计信息 - 运行时间: {uptime}s, "
                 f"读取: {self.stats['audio_read']}, "
                 f"发送: {self.stats['audio_sent']}, "
                 f"播放: {self.stats['audio_played']}")

    async def run(self):
        """主运行函数"""
        self.log("🚀 WebRTC B用户自动接听服务启动")
        self.log(f"🌐 服务器地址: {self.server_url}")

        # 初始化音频
        if not self.init_audio():
            self.log("❌ 音频初始化失败，退出程序", "error")
            return

        # 启动WebSocket客户端
        await self.websocket_client()

    def stop(self):
        """停止服务"""
        self.log("🛑 正在停止服务...")
        self.should_reconnect = False
        self.running = False
        self.call_in_progress = False

        # 关闭音频流
        if self.input_stream:
            try:
                self.input_stream.stop_stream()
                self.input_stream.close()
            except:
                pass

        if self.output_stream:
            try:
                self.output_stream.stop_stream()
                self.output_stream.close()
            except:
                pass

        if hasattr(self, 'audio'):
            try:
                self.audio.terminate()
            except:
                pass

        self.log("✅ 服务已停止")
        self.print_stats()


def signal_handler(signum, frame):
    """信号处理函数"""
    logger.info(f"📡 收到信号 {signum}")
    sys.exit(0)


async def main():
    """主函数"""
    # 可以在这里修改服务器地址
    SERVER_URL = "ws://192.168.1.8:8000/ws"

    # 创建客户端实例
    client = WebRTC_BUser_NoGUI(server_url=SERVER_URL)

    # 设置信号处理
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        await client.run()
    except KeyboardInterrupt:
        logger.info("👋 用户中断")
    finally:
        client.stop()


if __name__ == "__main__":
    # 运行主协程
    asyncio.run(main())