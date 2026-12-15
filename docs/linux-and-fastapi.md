# You already have a Linux server

A server can mean a program that answers requests or the machine running that program. Your laptop can run several servers while you keep using your normal desktop. A cloud VM is another computer that can do the same job.

| What you know | What it does here |
| --- | --- |
| Linux | Starts processes, schedules CPU time, provides filesystems and connects sockets. |
| FastAPI | Maps HTTP methods and paths to Python functions in the optional notes app. |
| Uvicorn | Listens on port 8000 and hands requests to FastAPI. |
| ReplicaStore gateway | Another HTTP server, on port 8800. Checks the file and coordinates its copies. |
| Three storage nodes | Separate Python processes, on ports 8801, 8802 and 8803. Each has a separate data folder. |
| systemd | A Linux service manager. It can start a program at boot and restart it after a crash. It is optional for the local demo. |

`127.0.0.1` means this machine. A port selects a listening service on the machine. You can run all four ReplicaStore services plus Uvicorn on the same laptop because they listen on different ports. Only one instance can normally bind each address and port combination.

## Watch Linux at work

Open a terminal in the project directory.

```bash
python3 -m replicastore up
```

Open a second terminal in the same directory.

```bash
ps -eo pid,ppid,cmd | grep '[r]eplicastore'
ss -ltnp | grep -E ':880[0-3] '
curl http://127.0.0.1:8800/health
python3 -m replicastore cluster
```

Look for the supervisor, one gateway and three storage processes. The supervisor starts and stops the others. If `ss` is missing, use the `cluster` command to inspect reachability. If another program uses a port in this range, start the lab with `python3 -m replicastore up --port 9100`. The client will learn the new URL from the local credentials file.

Upload something small. The command below uses the README so the original is always available.

```bash
ID=$(python3 -m replicastore upload README.md)
python3 -m replicastore inspect "$ID"
find .replicastore -name "$ID.*"
```

A one-chunk file normally has two matching paths. The files on disk contain the actual bytes. SQLite holds the name, size, hash and location of each copy. Never edit these files in your persistent lab. The disposable `demo` command performs its own corruption experiment.

## Connect a FastAPI app

The core lab runs with only standard-library Python. The optional [notes app](../examples/notes.py) shows how a familiar FastAPI application can use it. Leave `up` running. In another terminal, from the project root, run the following.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r examples/requirements.txt
python3 -m uvicorn examples.notes:app --host 127.0.0.1 --port 8000
```

If FastAPI and Uvicorn are already available in your chosen virtual environment, you can just run the last command.

1. Open [the FastAPI docs](http://127.0.0.1:8000/docs).
2. Expand **POST /notes** and click **Try it out**. Submit `{"text":"Hello from my Linux laptop"}`.
3. Copy the returned `id`. Enter it under **GET /notes/{oid}** and click **Execute**.
4. In a third terminal, use `python3 -m replicastore list`. The note appears as `note.txt`.

Here is the complete request path.

```mermaid
sequenceDiagram
    participant U as Browser
    participant F as FastAPI on Uvicorn
    participant G as ReplicaStore gateway
    participant A as First node
    participant B as Second node
    U->>F: POST /notes
    F->>G: Start an upload and send a part
    par Two durable writes
        G->>A: Store part
        A-->>G: Synced
    and
        G->>B: Store part
        B-->>G: Synced
    end
    F->>G: Finalize and verify
    G-->>F: Published object
    F-->>U: Note ID
```

The FastAPI handlers are ordinary `def` functions because the storage client performs blocking network and file I/O. They run in FastAPI's worker threads. Uvicorn can keep handling other requests.

The notes example has no login and shares your local storage namespace. Keep it on loopback. Stop Uvicorn with Ctrl+C and run `python3 -m replicastore list` again. Your notes still exist because the storage services are separate processes. Stop the local supervisor with Ctrl+C when finished.
