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
containers = ["client",  "kafka", "postgres", "trino"]


def reader_thread(process):
    global output_lines, running
    for line in iter(process.stdout.readline, b''):
        with lock:
            output_lines.append(line)
    running = False


def get_docker_stats(container):
    try:
        result = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{.NetIO}}", container],
            text=True
        ).strip()
        rx, tx = result.split("/")
        return {
            "rx": parse_bytes(rx.strip()),
            "tx": parse_bytes(tx.strip()),
            "error": ""
        }
    except Exception as e:
        return {"rx": 0, "tx": 0, "error": str(e)}


def parse_bytes(s):
    units = {"kB": 1000, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "B": 1}
    for u in units:
        if s.endswith(u):
            try:
                return int(float(s.replace(u, "")) * units[u])
            except:
                return 0
    return int(s)

@app.route('/start', methods=['POST'])
def start_capture():
    global proc, output_lines, running, docker_start_stats

    if running:
        return jsonify({"status": "already running"}), 400
    
    docker_start_stats = {c: get_docker_stats(c) for c in containers}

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

    docker_stop_stats = {c: get_docker_stats(c) for c in containers}
    docker_stats = {c : {
        "rx" : docker_stop_stats[c]["rx"] - docker_start_stats[c]["rx"],
        "tx" : docker_stop_stats[c]["tx"] - docker_start_stats[c]["tx"],
        "error" : f'{docker_stop_stats[c]["error"]}{docker_start_stats[c]["error"]}'
    } for c in containers}
    
    docker_filename = f"/data/networktraffic/docker_stats_{int(time.time())}.csv"
    with open(docker_filename, "w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(["container", "rx_bytes", "tx_bytes", "errors"])
        for container, stats in docker_stats.items():
            writer.writerow([container, stats["rx"], stats["tx"], stats["error"]])


    traffic_data = parse_traffic_output(output_lines)

    traffic_filename = f"/data/networktraffic/run_{int(time.time())}.csv"
    with open(traffic_filename, "w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(["timestamp", "from", "to", "bytes"])
        for row in traffic_data:
            writer.writerow(row)

    return jsonify({"status": "stopped", "docker_file": docker_filename, "traffic_filename": traffic_filename}), 200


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

