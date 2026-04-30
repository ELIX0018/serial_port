import serial
import serial.tools.list_ports
import threading
import time
from typing import List, Optional, Callable


class SerialManager:
    def __init__(self):
        self.serial_port: Optional[serial.Serial] = None
        self.is_connected: bool = False
        self.receive_thread: Optional[threading.Thread] = None
        self.batch_commands: List[str] = []
        self.current_command_index: int = 0
        self.is_batch_running: bool = False
        self.on_data_received: Optional[Callable] = None
        self.on_batch_complete: Optional[Callable] = None
        self.on_batch_progress: Optional[Callable] = None
        self._response_received: bool = False
        self._response_lock: threading.Lock = threading.Lock()

    def get_available_ports(self) -> List[str]:
        """获取可用的串口列表"""
        ports = serial.tools.list_ports.comports()
        return [port.device for port in ports]

    def connect(self, port: str = 'COM4', baudrate: int = 115200, 
                timeout: float = 1.0) -> bool:
        """连接到串口"""
        try:
            if self.serial_port and self.serial_port.is_open:
                self.disconnect()
            
            self.serial_port = serial.Serial(
                port=port,
                baudrate=baudrate,
                timeout=timeout,
                bytesize=serial.EIGHTBITS,
                parity=serial.PARITY_NONE,
                stopbits=serial.STOPBITS_ONE
            )
            self.is_connected = True
            
            self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
            self.receive_thread.start()
            
            return True
        except Exception as e:
            print(f"连接串口失败: {e}")
            self.is_connected = False
            return False

    def disconnect(self) -> bool:
        """断开串口连接"""
        try:
            self.stop_batch()
            self.is_connected = False
            
            if self.serial_port and self.serial_port.is_open:
                self.serial_port.close()
            
            if self.receive_thread and self.receive_thread.is_alive():
                self.receive_thread.join(timeout=2.0)
            
            self.serial_port = None
            return True
        except Exception as e:
            print(f"断开串口失败: {e}")
            return False

    def send_command(self, command: str, add_newline: bool = True) -> bool:
        """发送单个命令"""
        if not self.is_connected or not self.serial_port:
            return False
        
        try:
            data = command.encode('utf-8')
            if add_newline:
                data += b'\n'
            self.serial_port.write(data)
            return True
        except Exception as e:
            print(f"发送命令失败: {e}")
            return False

    def start_batch(self, commands: List[str]) -> bool:
        """开始批量发送命令"""
        if not self.is_connected:
            return False
        
        self.batch_commands = commands
        self.current_command_index = 0
        self.is_batch_running = True
        
        batch_thread = threading.Thread(target=self._batch_loop, daemon=True)
        batch_thread.start()
        
        return True

    def stop_batch(self) -> None:
        """停止批量发送"""
        self.is_batch_running = False

    def _batch_loop(self) -> None:
        """批量发送循环"""
        while self.is_batch_running and self.current_command_index < len(self.batch_commands):
            if not self.is_connected:
                break
            
            command = self.batch_commands[self.current_command_index].strip()
            if command:
                if self.on_batch_progress:
                    self.on_batch_progress(
                        self.current_command_index + 1,
                        len(self.batch_commands),
                        command
                    )
                
                self._set_response_received(False)
                self.send_command(command)
                
                timeout = 5.0
                start_time = time.time()
                response_received = False
                
                while time.time() - start_time < timeout and self.is_batch_running:
                    if self._check_response_received():
                        response_received = True
                        break
                    time.sleep(0.1)
                
                if not response_received:
                    if self.on_data_received:
                        self.on_data_received(f"[系统] 命令 '{command}' 响应超时\n")
            
            self.current_command_index += 1
            time.sleep(0.2)
        
        self.is_batch_running = False
        if self.on_batch_complete:
            self.on_batch_complete()

    def _check_response_received(self) -> bool:
        """检查是否收到响应"""
        with self._response_lock:
            if self._response_received:
                self._response_received = False
                return True
            return False

    def _set_response_received(self, received: bool = True) -> None:
        """设置响应接收状态"""
        with self._response_lock:
            self._response_received = received

    def _receive_loop(self) -> None:
        """接收数据循环"""
        buffer = b''
        while self.is_connected and self.serial_port:
            try:
                if self.serial_port.in_waiting > 0:
                    data = self.serial_port.read(self.serial_port.in_waiting)
                    buffer += data
                    
                    if b'\n' in buffer or len(buffer) > 1024:
                        try:
                            text = buffer.decode('utf-8', errors='replace')
                            self._set_response_received(True)
                            if self.on_data_received:
                                self.on_data_received(text)
                            buffer = b''
                        except Exception as e:
                            print(f"解码数据失败: {e}")
                else:
                    time.sleep(0.05)
            except Exception as e:
                if self.is_connected:
                    print(f"接收数据失败: {e}")
                break


serial_manager = SerialManager()
