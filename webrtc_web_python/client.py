import tkinter as tk
from tkinter import scrolledtext, messagebox
import threading
import asyncio
import websockets
import json
import pyaudio
import queue
import time
from datetime import datetime
import base64
import numpy as np


class WebRTC_BUser:
    def __init__(self, root):
        self.root = root
        self.root.title("WebRTC 对讲 - B用户自动接听")
        self.root.geometry("600x800")
        self.root.configure(bg='#f56565')

        # 状态变量
        self.websocket = None
        self.is_audio_muted = False
        self.call_in_progress = False
        self.my_client_id = None
        self.remote_client_id = None
        self.connected = False
        self.should_reconnect = True

        # 音频相关
        self.audio = pyaudio.PyAudio()
        self.input_stream = None
        self.output_stream = None
        self.audio_thread = None
        self.running = False

        # 音频格式
        self.format = pyaudio.paInt16
        self.channels = 1
        self.rate = 48000
        self.chunk = 960  # 20ms @ 48kHz

        # 音频队列
        self.audio_send_queue = queue.Queue(maxsize=100)
        self.audio_recv_queue = queue.Queue(maxsize=100)

        # 事件循环相关
        self.ws_thread = None
        self.ws_loop = None
        self.stop_event = threading.Event()

        self.setup_ui()
        self.start_event_loop()
        self.auto_connect()

    def setup_ui(self):
        """设置UI界面"""
        main_frame = tk.Frame(self.root, bg='white', bd=0)
        main_frame.pack(padx=20, pady=20, fill=tk.BOTH, expand=True)

        # 标题
        title_frame = tk.Frame(main_frame, bg='white')
        title_frame.pack(pady=(0, 10))

        title_label = tk.Label(title_frame, text="🎧 B用户 - 自动接听模式",
                               font=('Segoe UI', 16, 'bold'), fg='#f56565', bg='white')
        title_label.pack(side=tk.LEFT)

        badge = tk.Label(title_frame, text="自动", font=('Segoe UI', 10, 'bold'),
                         bg='#f56565', fg='white', padx=10, pady=2)
        badge.pack(side=tk.LEFT, padx=(10, 0))

        # 自动模式指示器
        self.auto_indicator = tk.Label(main_frame, text="🤖 正在初始化...",
                                       font=('Segoe UI', 12, 'bold'),
                                       bg='#f56565', fg='white', pady=10)
        self.auto_indicator.pack(fill=tk.X, pady=(0, 15))

        # 在线用户信息
        online_frame = tk.Frame(main_frame, bg='#f5f7fa', bd=0)
        online_frame.pack(fill=tk.X, pady=(0, 15))

        tk.Label(online_frame, text="👥 在线用户: ", font=('Segoe UI', 14),
                 bg='#f5f7fa', fg='#333').pack(side=tk.LEFT, padx=20, pady=15)

        self.online_count = tk.Label(online_frame, text="0", font=('Segoe UI', 24, 'bold'),
                                     bg='#f5f7fa', fg='#333')
        self.online_count.pack(side=tk.LEFT)

        self.client_id_label = tk.Label(main_frame, text="", font=('Segoe UI', 10),
                                        bg='white', fg='#666')
        self.client_id_label.pack(pady=(0, 10))

        # 麦克风指示器
        mic_frame = tk.Frame(main_frame, bg='white')
        mic_frame.pack(pady=10)

        self.mic_indicator = tk.Label(mic_frame, text="🎤", font=('Segoe UI', 48),
                                      bg='white', fg='#f56565')
        self.mic_indicator.pack()

        # 通话状态
        self.call_status = tk.Label(main_frame, text="⏳ 等待A用户呼叫...",
                                    font=('Segoe UI', 12),
                                    bg='#f0f0f0', fg='#333', pady=8)
        self.call_status.pack(fill=tk.X, pady=10)

        # 服务器地址输入
        server_frame = tk.Frame(main_frame, bg='white')
        server_frame.pack(fill=tk.X, pady=10)

        tk.Label(server_frame, text="信令服务器地址:", font=('Segoe UI', 10),
                 bg='white', fg='#555', anchor='w').pack(fill=tk.X)

        self.server_entry = tk.Entry(server_frame, font=('Segoe UI', 10),
                                     bd=2, relief=tk.GROOVE)
        # self.server_entry.insert(0, "ws://192.168.110.108:8000/ws")
        self.server_entry.insert(0, "ws://192.168.1.8:8000/ws")
        self.server_entry.pack(fill=tk.X, pady=(5, 0), ipady=8)

        # 控制按钮
        button_frame = tk.Frame(main_frame, bg='white')
        button_frame.pack(pady=15)

        self.reconnect_btn = tk.Button(button_frame, text="🔄 手动重连",
                                       font=('Segoe UI', 11, 'bold'),
                                       bg='#4a5568', fg='white',
                                       padx=20, pady=8,
                                       command=self.manual_reconnect)
        self.reconnect_btn.pack(side=tk.LEFT, padx=5)

        self.hangup_btn = tk.Button(button_frame, text="🛑 结束通话",
                                    font=('Segoe UI', 11, 'bold'),
                                    bg='#f56565', fg='white',
                                    padx=20, pady=8,
                                    state=tk.DISABLED,
                                    command=self.end_call)
        self.hangup_btn.pack(side=tk.LEFT, padx=5)

        self.mute_btn = tk.Button(button_frame, text="🔇 静音",
                                  font=('Segoe UI', 11, 'bold'),
                                  bg='#ed8936', fg='white',
                                  padx=20, pady=8,
                                  state=tk.DISABLED,
                                  command=self.toggle_mute)
        self.mute_btn.pack(side=tk.LEFT, padx=5)

        self.clear_btn = tk.Button(button_frame, text="🗑️ 清空调试",
                                   font=('Segoe UI', 11, 'bold'),
                                   bg='#a0aec0', fg='white',
                                   padx=20, pady=8,
                                   command=self.clear_debug)
        self.clear_btn.pack(side=tk.LEFT, padx=5)

        # 状态显示
        self.status_label = tk.Label(main_frame, text="⚪ 正在初始化...",
                                     font=('Segoe UI', 10),
                                     bg='#f8f9fa', fg='#333',
                                     anchor='w', padx=15, pady=10)
        self.status_label.pack(fill=tk.X, pady=10)

        # 调试面板
        tk.Label(main_frame, text="调试信息:", font=('Segoe UI', 10, 'bold'),
                 bg='white', fg='#333', anchor='w').pack(fill=tk.X, pady=(10, 5))

        self.debug_panel = scrolledtext.ScrolledText(main_frame, height=10,
                                                     font=('Courier New', 9),
                                                     bg='#1e1e1e', fg='#00ff00')
        self.debug_panel.pack(fill=tk.BOTH, expand=True)

    def start_event_loop(self):
        """启动独立的事件循环线程"""
        self.ws_loop = asyncio.new_event_loop()
        self.ws_thread = threading.Thread(target=self.run_event_loop, daemon=True)
        self.ws_thread.start()

    def run_event_loop(self):
        """运行事件循环"""
        asyncio.set_event_loop(self.ws_loop)
        self.ws_loop.run_forever()

    def debug_log(self, msg):
        """添加调试信息"""

        def update():
            timestamp = datetime.now().strftime('%H:%M:%S')
            self.debug_panel.insert(tk.END, f'[{timestamp}] {msg}\n')
            self.debug_panel.see(tk.END)
            print(f'[{timestamp}] {msg}')

        self.root.after(0, update)

    def set_status(self, text):
        """设置状态"""

        def update():
            self.status_label.config(text=text)
            self.debug_log(text)

        self.root.after(0, update)

    def update_mic_indicator(self):
        """更新麦克风指示器"""

        def update():
            if self.is_audio_muted:
                self.mic_indicator.config(text='🔇', fg='#f56565')
            else:
                self.mic_indicator.config(text='🎤', fg='#48bb78')

        self.root.after(0, update)

    def clear_debug(self):
        """清空调试面板"""
        self.debug_panel.delete(1.0, tk.END)

    def auto_connect(self):
        """自动连接服务器"""
        self.should_reconnect = True
        threading.Thread(target=self._connect_thread, daemon=True).start()

    def _connect_thread(self):
        """连接线程"""
        url = self.server_entry.get().strip()
        if not url:
            self.root.after(0, lambda: messagebox.showerror("错误", "请输入信令服务器地址"))
            return

        try:
            self.set_status("🔄 B用户自动连接中...")
            self.root.after(0, lambda: self.auto_indicator.config(text="🤖 正在连接服务器..."))

            # 初始化音频
            if not self.init_audio():
                return

            # 连接WebSocket
            self.debug_log(f"B用户连接信令服务器: {url}")
            asyncio.run_coroutine_threadsafe(
                self.websocket_client(url),
                self.ws_loop
            )

        except Exception as e:
            self.set_status(f"❌ 连接失败: {str(e)}")
            self.root.after(0, lambda: self.auto_indicator.config(text="🤖 连接失败 - 点击手动重连"))

    def init_audio(self):
        """初始化音频"""
        try:
            self.set_status("🎤 初始化音频设备...")

            # 打开输入流（麦克风）
            self.input_stream = self.audio.open(
                format=self.format,
                channels=self.channels,
                rate=self.rate,
                input=True,
                frames_per_buffer=self.chunk
            )
            self.debug_log(f"麦克风打开成功: {self.channels}通道, {self.rate}Hz")

            # 打开输出流（扬声器）
            self.output_stream = self.audio.open(
                format=self.format,
                channels=self.channels,
                rate=self.rate,
                output=True,
                frames_per_buffer=self.chunk
            )
            self.debug_log("扬声器打开成功")

            self.debug_log("✅ 音频设备初始化成功")
            return True

        except Exception as e:
            self.set_status(f"❌ 音频设备初始化失败: {str(e)}")
            return False

    async def websocket_client(self, url):
        """WebSocket客户端"""
        while self.should_reconnect and not self.stop_event.is_set():
            try:
                self.debug_log(f"尝试连接服务器: {url}")
                async with websockets.connect(url) as websocket:
                    self.websocket = websocket
                    self.connected = True

                    self.set_status("✅ 信令服务器已连接")
                    self.root.after(0, lambda: self.auto_indicator.config(text="🤖 已连接 - 等待A用户呼叫..."))
                    self.root.after(0, lambda: self.call_status.config(text="⏳ 等待A用户呼叫..."))

                    # 启动音频发送任务
                    asyncio.create_task(self.audio_sender())

                    # 接收消息
                    async for message in websocket:
                        await self.handle_message(message)

            except websockets.exceptions.ConnectionClosed:
                self.debug_log("WebSocket连接关闭")
                if self.should_reconnect:
                    self.set_status("⚪ 连接断开，5秒后自动重连...")
                    self.root.after(0, lambda: self.auto_indicator.config(text="🤖 连接断开 - 正在重连..."))
            except Exception as e:
                self.debug_log(f"WebSocket错误: {str(e)}")
                if self.should_reconnect:
                    self.set_status(f"❌ WebSocket错误: {str(e)}")

            self.connected = False
            self.websocket = None

            if self.should_reconnect and not self.stop_event.is_set():
                await asyncio.sleep(5)

    async def handle_message(self, message):
        """处理接收到的消息"""
        try:
            data = json.loads(message)
            self.debug_log(f"收到消息: {data['type']}")

            if data['type'] == 'welcome':
                self.my_client_id = data['clientId']
                self.root.after(0, lambda: self.client_id_label.config(text=f"B用户ID: {self.my_client_id}"))
                self.root.after(0, lambda: self.online_count.config(text=str(data['onlineCount'])))

            elif data['type'] == 'online_count':
                self.root.after(0, lambda: self.online_count.config(text=str(data['count'])))

            elif data['type'] == 'incoming_call':
                self.debug_log(f"📞 收到A用户 {data['fromId']} 的通话请求")
                self.debug_log("🤖 自动接受通话请求")

                self.remote_client_id = data['fromId']
                self.root.after(0, lambda: self.call_status.config(text="⏳ 正在建立连接..."))
                self.root.after(0, lambda: self.auto_indicator.config(text="🤖 接受通话中..."))

                # 发送接受通话
                if self.websocket:
                    await self.websocket.send(json.dumps({
                        'type': 'accept_call',
                        'fromId': data['fromId']
                    }))

            elif data['type'] == 'call_start':
                self.debug_log("✅ 通话开始")
                self.call_in_progress = True
                self.running = True

                # 启动音频处理线程
                self.audio_thread = threading.Thread(target=self.audio_processing, daemon=True)
                self.audio_thread.start()

                self.root.after(0, lambda: self.call_status.config(text="📞 通话中..."))
                self.root.after(0, lambda: self.auto_indicator.config(text="🤖 通话中"))
                self.root.after(0, lambda: self.hangup_btn.config(state=tk.NORMAL))
                self.root.after(0, lambda: self.mute_btn.config(state=tk.NORMAL))

            elif data['type'] == 'audio_data':
                # 接收音频数据
                try:
                    audio_data = base64.b64decode(data['data'])
                    self.audio_recv_queue.put(audio_data)
                except Exception as e:
                    self.debug_log(f"音频解码错误: {e}")

            elif data['type'] == 'hangup' or data['type'] == 'peer_disconnected':
                self.debug_log("对方挂断")
                self.end_call()
                self.set_status("通话结束")
                self.root.after(0, lambda: self.auto_indicator.config(text="🤖 已连接 - 等待A用户呼叫..."))

        except Exception as e:
            self.debug_log(f"消息处理错误: {str(e)}")

    async def audio_sender(self):
        """发送音频数据"""
        self.debug_log("音频发送协程启动")
        send_count = 0

        while self.connected:
            try:
                if not self.audio_send_queue.empty() and not self.is_audio_muted and self.call_in_progress:
                    audio_data = self.audio_send_queue.get_nowait()

                    # 转换为base64发送
                    base64_data = base64.b64encode(audio_data).decode('utf-8')

                    await self.websocket.send(json.dumps({
                        'type': 'audio_data',
                        'data': base64_data
                    }))

                    send_count += 1
                    if send_count % 100 == 0:
                        self.debug_log(f"已发送 {send_count} 帧音频")

                else:
                    await asyncio.sleep(0.01)

            except Exception as e:
                self.debug_log(f"音频发送错误: {str(e)}")
                await asyncio.sleep(0.1)

    def audio_processing(self):
        """音频处理线程"""
        self.debug_log("音频处理线程启动")
        read_count = 0
        play_count = 0

        while self.running and self.call_in_progress:
            try:
                # 读取麦克风音频
                if self.input_stream and not self.is_audio_muted:
                    try:
                        data = self.input_stream.read(self.chunk, exception_on_overflow=False)

                        # 放入发送队列
                        if not self.audio_send_queue.full():
                            self.audio_send_queue.put(data)
                            read_count += 1

                            if read_count % 100 == 0:
                                self.debug_log(f"读取麦克风 {read_count} 帧")
                    except Exception as e:
                        self.debug_log(f"音频读取错误: {str(e)}")

                # 播放接收到的音频
                if self.output_stream and not self.audio_recv_queue.empty():
                    try:
                        audio_data = self.audio_recv_queue.get_nowait()
                        self.output_stream.write(audio_data)
                        play_count += 1

                        if play_count % 100 == 0:
                            self.debug_log(f"播放音频 {play_count} 帧")
                    except Exception as e:
                        self.debug_log(f"音频播放错误: {str(e)}")

            except Exception as e:
                self.debug_log(f"音频处理错误: {str(e)}")
                break

            time.sleep(0.005)

        self.debug_log(f"音频处理线程结束，读取: {read_count}，播放: {play_count}")

    def manual_reconnect(self):
        """手动重连"""
        self.end_call()
        self.auto_connect()

    def end_call(self):
        """结束通话"""
        self.running = False
        self.call_in_progress = False

        # 等待音频线程结束
        if self.audio_thread and self.audio_thread.is_alive():
            self.audio_thread.join(timeout=1)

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

        # 更新按钮状态
        self.root.after(0, lambda: self.hangup_btn.config(state=tk.DISABLED))
        self.root.after(0, lambda: self.mute_btn.config(state=tk.DISABLED))

        if self.is_audio_muted:
            self.is_audio_muted = False
            self.root.after(0, lambda: self.mute_btn.config(text="🔇 静音"))
            self.update_mic_indicator()

        self.root.after(0, lambda: self.call_status.config(text="等待A用户呼叫..."))
        self.debug_log("通话已结束")

    def toggle_mute(self):
        """切换静音"""
        self.is_audio_muted = not self.is_audio_muted
        self.mute_btn.config(text="🎤 取消静音" if self.is_audio_muted else "🔇 静音")
        self.update_mic_indicator()
        self.debug_log("麦克风已静音" if self.is_audio_muted else "麦克风已取消静音")

    def on_closing(self):
        """关闭窗口时的清理"""
        self.should_reconnect = False
        self.stop_event.set()
        self.running = False
        self.call_in_progress = False

        if self.ws_loop and self.ws_loop.is_running():
            self.ws_loop.call_soon_threadsafe(self.ws_loop.stop)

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

        self.root.destroy()


if __name__ == "__main__":
    root = tk.Tk()
    app = WebRTC_BUser(root)
    root.protocol("WM_DELETE_WINDOW", app.on_closing)
    root.mainloop()