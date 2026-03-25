import socket
import os
import threading
import json
import uuid
import subprocess
from queue import Queue


SERVER_ADDRESS = '0.0.0.0'
SERVER_PORT = 9001
SAVE_DIR = "./tmp"
os.makedirs(SAVE_DIR, exist_ok=True)

jobs = {}
job_queue = Queue()
ip_jobs = {}
lock = threading.Lock()

# =========================
#  ユーティリティ
# =========================

def recv_exact(connection, size):
  data = b""
  while len(data) < size:
    chunk = connection.recv(size - len(data))
    if not chunk:
      raise Exception("Connection lost")
    data += chunk
  return data

def build_packet(json_obj, media_type=b"", payload=b""):
  json_bytes = json.dumps(json_obj).encode()
  header = (
    len(json_bytes).to_bytes(2, 'big') +
    len(media_type).to_bytes(1, 'big') +
    len(payload).to_bytes(5, 'big')
  )
  return header + json_bytes + media_type + payload


def parse_packet(connection):
  header = recv_exact(connection, 8)
  json_size = int.from_bytes(header[0:2], 'big')
  media_type_size = header[2]
  payload_size = int.from_bytes(header[3:], 'big')

  json_bytes = recv_exact(connection, json_size)
  media_type_bytes = recv_exact(connection, media_type_size)
  payload_bytes = recv_exact(connection, payload_size)

  return json.loads(json_bytes), media_type_bytes, payload_bytes

# =========================
#  FFMPEG処理
# =========================
def run_ffmpeg(job):
  input = job["input"]
  output = job["output"]
  op = job["operation"]

  try:
    if op == "compress":
      cmd = ["ffmpeg", "-i", input, "-vcodec", "libx264", "-crf", "28", output]
    elif op == "resize":
      res = job["resolution"]
      cmd = ["ffmpeg", "-i", input, "-vf", f"scale={res}", output]
    elif op == "audio":
      output = output.replace(".mp4", ".mp3")
      job["output"] = output
      cmd = ["ffmpeg", "-i", input, "-q:a", "0", "-map", "a", output]
    elif op == "gif":
      start = job["start"]
      end = job["end"]
      cmd = ["ffmpeg", "-ss", start, "-to", end, "-i", input, output]
    else:
      raise Exception("Unknown Operation")
    
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    job["status"] = "done"

  except Exception as e:
    job["status"] = "error"
    job["error"] = str(e)

# =========================
#  Worker
# =========================
def worker():
  while True:
    job_id = job_queue.get()
    job = jobs[job_id]

    try:
      run_ffmpeg(job)
    finally:
      with lock:
        ip_jobs.pop(job["ip"], None)

# =========================
#  Client
# =========================
def handle_client(connection, address):
  ip = address[0]
  try:
    request, media_type, payload = parse_packet(connection)

    # =========================
    # ステータス確認
    # =========================
    if request["operation"] == "status":
      job_id = request["job_id"]
      job = jobs.get(job_id)

      if not job:
        connection.sendall(build_packet({"status": "not_found"}))
        return
      
      if job["status"] != "done":
        connection.sendall(build_packet({"status": job["status"]}))
        return
      
      with open(job["output"], "rb") as f:
        data = f.read()

      connection.sendall(build_packet(
        {"status": "done"},
        job["output"].split(".")[-1].encode(),
        data
      ))

      os.remove(job["input"])
      os.remove(job["output"])
      del jobs[job_id]

      return
    
    # =========================
    # 新規ジョブ
    # =========================
    with lock:
      if ip in ip_jobs:
        connection.sendall(build_packet({"error": "One job per IP"}))
        return
      
      ip_jobs[ip] = True


    job_id = str(uuid.uuid4())
    input_path = os.path.join(SAVE_DIR, job_id+".mp4")
    output_path = os.path.join(SAVE_DIR, job_id+"_out.mp4")

    with open(input_path, "wb") as f:
      f.write(payload)

    jobs[job_id] = {
      "status": "processing",
      "input": input_path,
      "output": output_path,
      "operation": request["operation"],
      "ip": ip,
      **request
    }

    job_queue.put(job_id)

    connection.sendall(build_packet({
      "status": "accepted",
      "job_id": job_id
    }))

  except Exception as e:
    connection.sendall(build_packet({"error": str(e)}))

  finally:
    connection.close()

# =========================
# Server Start
# =========================
def start():
  threading.Thread(target=worker, daemon=True).start()

  sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  sock.bind((SERVER_ADDRESS, SERVER_PORT))
  sock.listen()

  print(f"[START] {SERVER_PORT}")

  while True:
    connection, address = sock.accept()
    threading.Thread(target=handle_client, args=(connection, address), daemon=True).start()

if __name__ == "__main__":
  start()