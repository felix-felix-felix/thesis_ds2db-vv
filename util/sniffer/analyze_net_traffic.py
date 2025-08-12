import subprocess
import threading
import signal
import time
import csv
from flask import Flask, request, jsonify

app = Flask(__name__)

proc = None
output_lines = []
lock = threading.Lock()
running = False


def reader_thread(process):
    global output_lines, running
    for line in iter(process.stdout.readline, b''):
        with lock:
            output_lines.append(line.decode())
    running = False


@app.route('/start', methods=['POST'])
def start_capture():
    global proc, output_lines, running

    if running:
        return jsonify({"status": "already running"}), 400

    proc = subprocess.Popen(
        ["./analyze_net_traffic.sh"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=1,
        text=True,
        preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_IGN)
    )
    output_lines = []
    running = True

    threading.Thread(target=reader_thread, args=(proc,), daemon=True).start()
    return jsonify({"status": "started"}), 200


@app.route('/stop', methods=['POST'])
def stop_capture():
    global proc, output_lines, running

    if not running or proc is None:
        return jsonify({"status": "not running"}), 400

    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()

    running = False

    traffic_data = parse_traffic_output(output_lines)

    filename = f"/data/networktraffic/run_{int(time.time())}.csv"
    with open(filename, "w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(["timestamp", "from", "to", "bytes"])
        for row in traffic_data:
            writer.writerow(row)

    return jsonify({"status": "stopped", "file": filename}), 200


def parse_traffic_output(lines):
    data = []
    capture = False

    for line in lines:
        line = line.strip()
        if line == "Traffic (bytes sent):":
            capture = True
            continue
        if capture:
            if not line:
                capture = False
                continue
            parts = line.split()
            if len(parts) == 4:
                timestamp = parts[0]
                src = parts[1]
                dst = parts[2]
                try:
                    bytes_sent = int(parts[3])
                except ValueError:
                    continue
                data.append([timestamp, src, dst, bytes_sent])

    return data


@app.route('/')
def status():
    return jsonify({"running": running})


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)

