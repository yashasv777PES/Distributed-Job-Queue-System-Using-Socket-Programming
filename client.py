import socket
import threading
import sys

HOST = '127.0.0.1'
PORT = 5000

# Create socket
client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
client.connect((HOST, PORT))

# Send authentication
client.send("1234:client\n".encode())


# 🔹 Function to receive messages from server
def receive_messages():
    while True:
        try:
            msg = client.recv(1024).decode()
            if msg:
                # Clear current line and print result cleanly
                sys.stdout.write("\r" + " " * 50 + "\r")
                print(msg.strip())

                # Show prompt again
                sys.stdout.write("Enter job: ")
                sys.stdout.flush()

        except:
            break


# 🔹 Start receiver thread
threading.Thread(target=receive_messages, daemon=True).start()


# 🔹 Main loop
while True:
    try:
        job = input("Enter job: ")
        client.send((job + "\n").encode())
    except:
        break
