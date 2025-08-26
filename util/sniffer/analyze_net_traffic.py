import subprocess
import threading
import signal
import time
from datetime import datetime
import csv
from flask import Flask, request, jsonify
capture_thread = None

app = Flask(__name__)

output_lines = {}
running = False
containers = ["client",  "kafka", "postgres", "trino"]


def parse_bytes(s):
    print(f".{s}.")
    units = {"kB": 1024, "MB": 1024**2, "GB": 1024**3, "B": 1}
    for u in units:
        print(f"u {u} : {s.endswith(u)}")
        if s.endswith(u):
            try:
                return int(float(s.replace(u, "")) * units[u])
            except:
                return 0
    return int(s)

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


@app.route('/start', methods=['POST'])
def start_capture():
    global proc, output_lines, running, docker_start_stats

    if running:
        return jsonify({"status": "already running"}), 400
  
    running = True
    capture_thread = threading.Thread(target=capture, daemon=True)
    capture_thread.start()
    return jsonify({"status": "started"}), 200 

def capture():
    global running, output_lines
    while running:
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        docker_stats = {c: get_docker_stats(c) for c in containers}
        output_lines[timestamp] = docker_stats
        time.sleep(1)


@app.route('/stop', methods=['POST'])
def stop_capture():
    global running, output_lines

    if not running:
        return jsonify({"status": "not running"}), 400

    running = False
    if capture_thread:
        capture_thread.join()

    docker_filename = f"/data/networktraffic/docker_stats_{int(time.time())}.csv"
    with open(docker_filename, "w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(["time", "container", "rx_bytes", "tx_bytes", "errors"])
        for timestamp, stats_dict in output_lines.items():
            for container, stats in stats_dict.items():
                writer.writerow([timestamp, container, stats["rx"], stats["tx"], stats["error"]])

    return jsonify({"status": "stopped", "docker_file": docker_filename}), 200

@app.route('/')
def status():
    return jsonify({"running": running})


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)

