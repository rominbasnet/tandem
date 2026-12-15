# Deployment guide

Pick one mode. Start with the foreground lab, move to Compose to try PostgreSQL, then use four separate Linux hosts to study machine and network failures. Keep the instances isolated. These examples use unencrypted HTTP between services.

## One Linux computer

Run `python3 -m replicastore up`. The parent starts three storage daemons and one gateway. Only loopback addresses are used. SQLite uses WAL and full synchronization. Logs go to `.replicastore/services.log`. Run `tail -f .replicastore/services.log` to watch service startup and errors. The local cluster uses 8800–8803 by default. Stop it before running Compose on port 8800.

## Docker Compose with PostgreSQL

Use Docker Engine with Compose v2 and Python 3.11+. The first build needs internet access to obtain images and the PostgreSQL driver. Run all commands from the repository root.

```bash
python3 deploy/init.py
docker compose --profile monitoring config --quiet
docker compose --profile monitoring up --build -d
docker compose ps
```

The initialization script creates `.env` with random credentials and a private directory for the metrics credential. It preserves an existing environment file. Do not publish these files. Keep the original credentials while reusing database volumes. Use `docker compose up --build -d` to skip the monitoring services.

To use the Python CLI on the host, export only the client variables in a fresh terminal.

```bash
export RS_URL=$(sed -n 's/^RS_URL=//p' .env)
export RS_TOKEN=$(sed -n 's/^RS_TOKEN=//p' .env)
export RS_ADMIN_TOKEN=$(sed -n 's/^RS_ADMIN_TOKEN=//p' .env)
python3 -m replicastore cluster
ID=$(python3 -m replicastore upload README.md)
docker compose stop node-b
python3 -m replicastore verify "$ID"
python3 -m replicastore scrub
docker compose start node-b
python3 -m replicastore cluster
```

For a visible failure on every run, upload a file with at least three chunks. The small README may land entirely on A and C. Use `docker compose logs -f gateway` to investigate errors.

- [Grafana](http://127.0.0.1:3000) uses the username `admin` and `RS_GRAFANA_PASSWORD` from the generated file. Open **Dashboards** and select **ReplicaStore / Cluster health**.
- [Prometheus](http://127.0.0.1:9090) scrapes `/metrics` every five seconds. The monitoring containers are trusted because Prometheus holds an administrator token.
- Only loopback ports for the gateway and monitoring interfaces are published. PostgreSQL and the nodes stay on the Compose network.

Stop with `docker compose --profile monitoring down`. Named volumes retain data. In that terminal run `unset RS_URL RS_TOKEN RS_ADMIN_TOKEN` before switching back to the local lab.

## Four Linux machines with systemd and Ansible

Assume a private lab with Python 3.11+, SQLite, systemd, a sudo-capable SSH user and four hosts. Use a controller with Ansible Core. Use your own trusted private IPv4 addresses. Restrict node TCP port 8801 so only the gateway can connect. The gateway binds to loopback on its host. The template uses SQLite on the gateway, distinct storage folders on each machine and separate credentials for clients, administration and node traffic.

1. Copy `deploy/ansible/inventory.example.ini` to `deploy/ansible/inventory.ini` and replace the example addresses and SSH usernames. Node IDs must be unique.
2. Run `python3 deploy/init.py` on the controller. Export `RS_TOKEN` and `RS_ADMIN_TOKEN` as above. Export the internal key with `export RS_NODE_TOKEN=$(sed -n 's/^RS_NODE_TOKEN=//p' .env)`.
3. Review the systemd template in `deploy/systemd/replicastore@.service` and the play in `deploy/ansible/deploy.yml`.
4. Check and apply it against the machines you intend to configure.

```bash
ansible-playbook -i deploy/ansible/inventory.ini deploy/ansible/deploy.yml --syntax-check
ansible-playbook -i deploy/ansible/inventory.ini deploy/ansible/deploy.yml --ask-become-pass
```

The play creates a dedicated service account and installs code under `/opt/replicastore`. Systemd reads root-owned environment files under `/etc/replicastore` and prepares the state directory under `/var/lib`. Check each node with `systemctl status replicastore@node` and the controller with `journalctl -u replicastore@gateway -n 50`. Updates are serial, and a gateway restart interrupts access.

To use the local CLI with the remote lab, forward the gateway port over SSH. Replace the example account and address with the actual gateway.

```bash
ssh -N -L 127.0.0.1:9800:127.0.0.1:8800 ubuntu@10.10.0.10
```

In a second terminal export the matching client keys and run `export RS_URL=http://127.0.0.1:9800`. Try `python3 -m replicastore cluster`. The SSH tunnel protects the client connection. Use a separately secured private network for internal traffic.

## Maintenance

Drain a storage node before planned maintenance. Force a scrub, check placements, then stop the node. Leave two healthy destinations with spare capacity. Restart the node, undrain and scrub again. Never reboot all hosts at once during a repair. Keep independent backups of both the catalog and data. A change to a PostgreSQL DSN does not migrate an existing SQLite catalog.
