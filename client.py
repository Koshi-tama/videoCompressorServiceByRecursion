import socket
import json
import time
import sys
import os

SERVER_ADDRESS = "0.0.0.0"
SERVER_PORT = 9001


def build_packet(json_obj, media_type=b"", payload=b""):
  json_bytes = json.dumps(json_obj).encode()
  header = (
    len(json_bytes).to_bytes(2, 'big') +
    len(media_type).to_bytes(1, 'big') +
    len(payload).to_bytes(5, 'big')
  )

  return header + json_bytes + media_type + payload

def recv_exact(sock, size):
  data = b""
  while len(data) < size:
    data += sock.recv(size - len(data))
  return data

def parse_packet(sock):
  header = recv_exact(sock, 8)
  json_size = int.from_bytes(header[:2], 'big')
  media_size = header[2]
  payload_size = int.from_bytes(header[3:], 'big')

  json_bytes = recv_exact(sock, json_size)
  media_bytes = recv_exact(sock, media_size)
  payload_bytes = recv_exact(sock, payload_size)

  return json.loads(json_bytes), media_bytes, payload_bytes


def send_request(req, file_path=None):
  sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  sock.connect((SERVER_ADDRESS, SERVER_PORT))

  payload = b""
  media = b""

  if file_path:
    with open(file_path, "rb") as f:
      payload = f.read()

    media = b"mp4"

  sock.sendall(build_packet(req, media, payload))
  res, media, payload = parse_packet(sock)
  sock.close()

  return res, media, payload

def main():
  file_path = sys.argv[1]

  res, _, _ = send_request({
    "operation": "compress"
  }, file_path)

  job_id = res["job_id"]
  print("Job: ", job_id)

  while True:
    time.sleep(5)

    res, media, payload = send_request({
      "operation": "status",
      "job_id": job_id
    })

    print("Status: ", res["status"])

    if res["status"] == "done":
      ext = media.decode()
      with open("output." + ext, "wb") as f:
        f.write(payload)
      print("DownLoaded!")
      break


if __name__ == "__main__":
  main()