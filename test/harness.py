#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Прогон плагина «Маруся» без ядра: harness играет роль Джарвиса по протоколу 2
(u32 LE длина + JSON по stdin/stdout), отправляет realtime.open/feed/close и собирает события.

   harness.py ПУТЬ_К_БИНАРНИКУ(в контейнере) КАТАЛОГ_ДАННЫХ WAV1 [WAV2 …] [--say «фраза»]
Бинарник запускается в контейнере alpine:3.24 (arm64) с доступом к сети; данные плагина — в
КАТАЛОГ_ДАННЫХ (там появится account.json). Озвучка сохраняется в КАТАЛОГ_ДАННЫХ/harness_out.wav."""

import base64
import json
import queue
import struct
import subprocess
import sys
import threading
import time
import wave

args = [a for a in sys.argv[1:] if not a.startswith('--')]
say = None
if '--say' in sys.argv:
    say = sys.argv[sys.argv.index('--say') + 1]
    args.remove(say)
binary, data_dir, wavs = args[0], args[1], args[2:]

cmd = ['docker', 'run', '--rm', '-i', '-v', f'{data_dir}:/data', '-v', f'{binary}:/marusa-plugin:ro', '-w', '/data',
       'alpine:3.24', '/marusa-plugin']
proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
errors: "queue.Queue[str]" = queue.Queue()
frames: "queue.Queue[dict]" = queue.Queue()


def read_frames():
    while True:
        head = proc.stdout.read(4)
        if len(head) < 4:
            break
        (n,) = struct.unpack('<I', head)
        data = proc.stdout.read(n)
        try:
            frames.put(json.loads(data))
        except Exception as e:
            errors.put(f'bad frame: {e}')


def read_errors():
    for line in proc.stderr:
        errors.put(line.rstrip().decode('utf-8', 'replace'))


threading.Thread(target=read_frames, daemon=True).start()
threading.Thread(target=read_errors, daemon=True).start()
next_id = 1
t0 = time.time()
audio = bytearray()
log = []


def log_line(text):
    line = f'+{time.time() - t0:6.2f} с  {text}'
    log.append(line)
    print(line, flush=True)


def send(method, params):
    global next_id
    i = next_id
    next_id += 1
    data = json.dumps({'id': i, 'method': method, 'params': params}).encode()
    proc.stdin.write(struct.pack('<I', len(data)) + data)
    proc.stdin.flush()
    return i


def wait_reply(i, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            f = frames.get(timeout=max(0.05, deadline - time.time()))
        except queue.Empty:
            continue
        if f.get('id') == i and 'method' not in f:
            return f
        handle(f)
    raise TimeoutError(f'нет ответа на id {i}')


def handle(f):
    if 'method' in f:
        # запрос плагина к ядру
        rid, method, p = f['id'], f['method'], f.get('params', {})
        if method == 'realtime.event':
            kind, value = p.get('kind'), p.get('value')
            if kind == 'audio':
                audio.extend(base64.b64decode(value))
                log_line(f'событие audio {len(base64.b64decode(value)) // 2} отсчётов')
            elif kind in ('user', 'bot', 'error'):
                log_line(f'событие {kind}{" (final)" if p.get("final") else ""}: {str(value)[:160]!r}')
            else:
                log_line(f'событие {kind} {value}')
        else:
            log_line(f'запрос плагина: {method} {json.dumps(p, ensure_ascii=False)[:120]}')
        data = json.dumps({'id': rid, 'result': None}).encode()
        proc.stdin.write(struct.pack('<I', len(data)) + data)
        proc.stdin.flush()


def pump(seconds):
    end = time.time() + seconds
    while time.time() < end:
        try:
            handle(frames.get(timeout=0.05))
        except queue.Empty:
            pass
    try:
        while True:
            log_line('stderr: ' + errors.get_nowait())
    except queue.Empty:
        pass


mic: "queue.Queue[bytes | None]" = queue.Queue()


def feeder():
    """Микрофон как у ядра: кадры по 20 мс непрерывно, тишиной в том числе."""
    while True:
        try:
            frame = mic.get(timeout=0.02)
        except queue.Empty:
            frame = b'\0' * 640
        if frame is None:
            break
        send('realtime.feed', {'id': 's1', 'pcm': base64.b64encode(frame).decode()})
        time.sleep(0.02)


def feed_wav(path, trailing_silence=1.0):
    w = wave.open(path)
    pcm = w.readframes(w.getnframes())
    if w.getframerate() != 16000 or w.getnchannels() != 1:
        raise SystemExit('нужен WAV 16 кГц моно')
    pcm += b'\0' * int(16000 * 2 * trailing_silence)
    for i in range(0, len(pcm), 640):
        mic.put(pcm[i:i + 640])
    # ждём, пока эти кадры уйдут в реальном темпе
    time.sleep(0.02 * (len(pcm) // 640 + 1) + 0.3)


threading.Thread(target=feeder, daemon=True).start()
send('init', {'api': 2, 'settings': {}, 'info': {}})
r = wait_reply(1, 10)
log_line(f'init → {json.dumps(r, ensure_ascii=False)[:200]}')
r = wait_reply(send('realtime.open', {'id': 's1', 'instructions': '', 'voice': '', 'model': '', 'language': 'ru', 'input_rate': 16000, 'tools': []}), 20)
log_line(f'open → {r}')
pump(2.0)
if say:
    proc.stdin.write(b'')
    threading.Thread(target=lambda: wait_reply(send('realtime.say', {'id': 's1', 'text': say}), 20), daemon=True).start()
    pump(12.0)
for path in wavs:
    feed_wav(path)
    pump(40.0)
mic.put(None)
send('realtime.close', {'id': 's1'})
pump(1.5)
try:
    while True:
        log_line('stderr: ' + errors.get_nowait())
except queue.Empty:
    pass
if audio:
    out = f'{data_dir}/harness_out.wav'
    w = wave.open(out, 'wb'); w.setnchannels(1); w.setsampwidth(2); w.setframerate(24000); w.writeframes(bytes(audio)); w.close()
    log_line(f'озвучка сохранена: {out}, {len(audio) / 48000:.1f} с')
proc.stdin.close()
try:
    proc.wait(timeout=5)
except subprocess.TimeoutExpired:
    proc.kill()
