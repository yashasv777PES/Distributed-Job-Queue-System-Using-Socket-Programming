import socket
import time
import random

HOST = '127.0.0.1'
PORT = 5000

worker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
worker.connect((HOST, PORT))

# ✅ send with newline
worker.send("1234:worker\n".encode())

def recv_line(conn):
    data = ""
    while not data.endswith("\n"):
        data += conn.recv(1024).decode()
    return data.strip()

while True:
    try:
        data = recv_line(worker)

        if data:
            job_id, task = data.split(":")
            print(f"Working on Job {job_id}: {task}")

            time.sleep(random.randint(2, 5))

            if random.random() < 0.2:
                print("Worker crashed (simulated)")
                break

            worker.send(f"Job {job_id} done\n".encode())

    except:
        break

worker.close()