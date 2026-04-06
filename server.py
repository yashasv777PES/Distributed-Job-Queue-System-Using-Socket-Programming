import socket
import threading
import queue
import time

HOST = '127.0.0.1'
PORT = 5000
AUTH_KEY = "1234"

job_queue = queue.Queue()
job_status = {}
job_data = {}
job_time = {}
job_result = {}
job_client = {}   # ⭐ store client connection

job_id_counter = 0
lock = threading.Lock()
TIMEOUT = 10


def log(msg):
    print(f"[LOG] {msg}")


# ✅ Safe receive
def recv_line(conn):
    data = ""
    while not data.endswith("\n"):
        chunk = conn.recv(1024).decode()
        if not chunk:
            return None
        data += chunk
    return data.strip()


# 🔵 CLIENT HANDLER
def handle_client(conn):
    global job_id_counter
    while True:
        try:
            data = recv_line(conn)
            if not data:
                break

            with lock:
                job_id_counter += 1
                job_id = job_id_counter
                job_queue.put(job_id)
                job_status[job_id] = "pending"
                job_data[job_id] = data
                job_client[job_id] = conn   # ⭐ store client

            log(f"Job {job_id} added: {data}")
            conn.send(f"Job {job_id} submitted\n".encode())

        except:
            break

    conn.close()


# 🟡 WORKER HANDLER
def handle_worker(conn):
    while True:
        job_id = None

        with lock:
            if not job_queue.empty():
                job_id = job_queue.get()
                job_status[job_id] = "running"
                job_time[job_id] = time.time()

        if job_id:
            task = job_data[job_id]

            try:
                conn.send(f"{job_id}:{task}\n".encode())

                result = recv_line(conn)

                if not result:
                    log(f"Worker disconnected during job {job_id}")
                    requeue_job(job_id)
                    break

                with lock:
                    job_status[job_id] = "done"
                    job_result[job_id] = result

                log(f"Completed {job_id}: {result}")

                # ⭐ SEND RESULT BACK TO CLIENT
                client_conn = job_client.get(job_id)
                if client_conn:
                    try:
                        client_conn.send(f"Result of {job_id}: {result}\n".encode())
                    except:
                        log(f"Client disconnected before receiving result")

            except:
                log(f"Worker failed on job {job_id}")
                requeue_job(job_id)
                break

        else:
            time.sleep(1)

    conn.close()


# 🔁 REQUEUE
def requeue_job(job_id):
    if job_status.get(job_id) != "done":
        job_status[job_id] = "pending"
        job_queue.put(job_id)


# ⏱️ TIMEOUT MONITOR
def monitor_jobs():
    while True:
        time.sleep(2)
        current_time = time.time()

        with lock:
            for job_id in list(job_status.keys()):
                if job_status[job_id] == "running":
                    if current_time - job_time[job_id] > TIMEOUT:
                        log(f"Timeout! Reassigning job {job_id}")
                        requeue_job(job_id)


# 🚀 SERVER START
def start_server():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen()

    log("Server started...")

    threading.Thread(target=monitor_jobs, daemon=True).start()

    while True:
        conn, addr = server.accept()
        log(f"Connected: {addr}")

        try:
            data = recv_line(conn)
            if not data:
                conn.close()
                continue

            parts = data.split(":")
            if len(parts) != 2:
                conn.close()
                continue

            key, role = parts

            if key != AUTH_KEY:
                log("Invalid AUTH KEY")
                conn.close()
                continue

            if role == "client":
                threading.Thread(target=handle_client, args=(conn,)).start()
            elif role == "worker":
                threading.Thread(target=handle_worker, args=(conn,)).start()
            else:
                conn.close()

        except:
            conn.close()


start_server()
