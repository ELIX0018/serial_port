from flask import Flask, render_template, jsonify, request, Response
from serial_manager import serial_manager
import threading
import json
import time

app = Flask(__name__)

data_buffer = []
buffer_lock = threading.Lock()
clients = []

def on_data_received(data):
    """处理接收到的数据"""
    with buffer_lock:
        data_buffer.append({
            'type': 'data',
            'content': data,
            'timestamp': time.time()
        })
        if len(data_buffer) > 1000:
            data_buffer.pop(0)
    
    for client in clients[:]:
        try:
            client['event'].set()
        except:
            clients.remove(client)

def on_batch_progress(current, total, command):
    """处理批量发送进度"""
    with buffer_lock:
        data_buffer.append({
            'type': 'progress',
            'current': current,
            'total': total,
            'command': command,
            'timestamp': time.time()
        })
    
    for client in clients[:]:
        try:
            client['event'].set()
        except:
            clients.remove(client)

def on_batch_complete():
    """处理批量发送完成"""
    with buffer_lock:
        data_buffer.append({
            'type': 'batch_complete',
            'timestamp': time.time()
        })
    
    for client in clients[:]:
        try:
            client['event'].set()
        except:
            clients.remove(client)

serial_manager.on_data_received = on_data_received
serial_manager.on_batch_progress = on_batch_progress
serial_manager.on_batch_complete = on_batch_complete

@app.route('/')
def index():
    """首页"""
    return render_template('index.html')

@app.route('/api/ports', methods=['GET'])
def get_ports():
    """获取可用串口列表"""
    ports = serial_manager.get_available_ports()
    return jsonify({
        'success': True,
        'ports': ports
    })

@app.route('/api/connect', methods=['POST'])
def connect():
    """连接串口"""
    data = request.json
    port = data.get('port', 'COM4')
    baudrate = data.get('baudrate', 115200)
    
    success = serial_manager.connect(port=port, baudrate=int(baudrate))
    
    return jsonify({
        'success': success,
        'message': '连接成功' if success else '连接失败',
        'is_connected': serial_manager.is_connected
    })

@app.route('/api/disconnect', methods=['POST'])
def disconnect():
    """断开串口连接"""
    success = serial_manager.disconnect()
    
    return jsonify({
        'success': success,
        'message': '断开成功' if success else '断开失败',
        'is_connected': serial_manager.is_connected
    })

@app.route('/api/status', methods=['GET'])
def get_status():
    """获取连接状态"""
    return jsonify({
        'success': True,
        'is_connected': serial_manager.is_connected,
        'is_batch_running': serial_manager.is_batch_running
    })

@app.route('/api/send', methods=['POST'])
def send_command():
    """发送单个命令"""
    if not serial_manager.is_connected:
        return jsonify({
            'success': False,
            'message': '串口未连接'
        }), 400
    
    data = request.json
    command = data.get('command', '')
    add_newline = data.get('add_newline', True)
    
    if not command:
        return jsonify({
            'success': False,
            'message': '命令不能为空'
        }), 400
    
    success = serial_manager.send_command(command, add_newline=add_newline)
    
    return jsonify({
        'success': success,
        'message': '发送成功' if success else '发送失败'
    })

@app.route('/api/batch', methods=['POST'])
def start_batch():
    """开始批量发送命令"""
    if not serial_manager.is_connected:
        return jsonify({
            'success': False,
            'message': '串口未连接'
        }), 400
    
    data = request.json
    commands_text = data.get('commands', '')
    
    if not commands_text:
        return jsonify({
            'success': False,
            'message': '命令不能为空'
        }), 400
    
    commands = [cmd.strip() for cmd in commands_text.split('\n') if cmd.strip()]
    
    if len(commands) == 0:
        return jsonify({
            'success': False,
            'message': '没有有效的命令'
        }), 400
    
    success = serial_manager.start_batch(commands)
    
    return jsonify({
        'success': success,
        'message': '批量发送已开始' if success else '批量发送失败',
        'total_commands': len(commands)
    })

@app.route('/api/batch/stop', methods=['POST'])
def stop_batch():
    """停止批量发送"""
    serial_manager.stop_batch()
    
    return jsonify({
        'success': True,
        'message': '批量发送已停止',
        'is_batch_running': serial_manager.is_batch_running
    })

@app.route('/api/stream')
def stream():
    """SSE 流，用于实时推送数据"""
    def event_stream():
        client = {
            'event': threading.Event(),
            'last_index': len(data_buffer)
        }
        clients.append(client)
        
        try:
            while True:
                client['event'].wait(timeout=30.0)
                client['event'].clear()
                
                with buffer_lock:
                    while client['last_index'] < len(data_buffer):
                        item = data_buffer[client['last_index']]
                        client['last_index'] += 1
                        
                        yield f"data: {json.dumps(item, ensure_ascii=False)}\n\n"
        except GeneratorExit:
            if client in clients:
                clients.remove(client)
    
    return Response(
        event_stream(),
        mimetype='text/event-stream',
        headers={
            'Cache-Control': 'no-cache',
            'X-Accel-Buffering': 'no',
            'Connection': 'keep-alive'
        }
    )

if __name__ == '__main__':
    print("=" * 50)
    print("串口通讯工具已启动")
    print("访问地址: http://localhost:5000")
    print("=" * 50)
    app.run(host='0.0.0.0', port=5000, debug=True, threaded=True)
