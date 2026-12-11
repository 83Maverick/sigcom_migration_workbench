# Deployment guide

For the engineer who has to run the Sigcom Migration Workbench on a server. Read the
[security model](#1-security-model-read-this-first) before anything else.

## 1. Security model (read this first)

* The web UI has its own **sign-in** (local accounts: Administrator and User; accounts in `config/users.json`,
  audit trail in `output/audit_log.jsonl`). The first visit asks for the first administrator, so open it yourself
  right after deploying. Anyone who can sign in can run extracts, run SQL against the staging database and
  **load data into the target systems**; only administrators manage users and connections.
* Sign-in does not encrypt traffic: passwords and session cookies travel in clear text over plain HTTP.
* By default it listens on `127.0.0.1` only and rejects any request whose `Host` header is not a
  loopback name. Writes need an `X-Sigcom-UI: 1` header.
* Therefore a deployment must put **authentication in front of it** (reverse proxy with SSO / basic
  auth / VPN / SSH tunnel). Never publish port 8765 directly to a network.
* Secrets live in `.env` (gitignored). Connection YAML files hold only `${VAR}` references.
* Run the service as an unprivileged user and give it the least-privileged accounts in the source,
  target and staging systems.

## 2. Requirements

| Item | Requirement |
|---|---|
| Python | 3.10 or newer |
| Packages | `pip install -r requirements.txt` (PostgreSQL driver included; add `pymysql`, `pyodbc` or `oracledb` for other databases) |
| Network | Outbound HTTPS to the source/target systems (Salesforce, Veeva Vault, ...), and to the staging database port |
| Staging database | Any SQLAlchemy-supported database. The service account needs `CREATE TABLE`, `DROP TABLE`, `INSERT`, `SELECT`, and `CREATE PROCEDURE` if stored procedures are used |
| Disk | Persistent folders for `config/`, `output/` and `.env` |
| Salesforce | The API user needs the *API Enabled* permission and, for username/password login, *Use Any API Client* (or an equivalent permission set). Add the security token to the connection if the server IP is not in the org's trusted range |
| Veeva Vault | An API user with object read/create permissions; migration mode needs the *Record Migration* permission |

## 3. Install

```bash
git clone <repository-url> sigcom && cd sigcom
python -m venv .venv
. .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env            # then edit; see section 4
python -m sigcom serve --no-browser --port 8765
```

Open `http://localhost:8765` (through the proxy in production), then **Connections -> Add
connection** and *Save & test* each system. Test the pipeline with a small **Row limit** on the
Extract page first.

## 4. Configuration

| What | Where | Notes |
|---|---|---|
| Run settings | `config/sigcom.yaml` | Date formats, optional `run.results_connection` / `run.results_prefix` |
| Connections | `config/connections/*.yaml` | Created by the UI; **gitignored** because they hold environment-specific hosts and users |
| Secrets | `.env` in the working directory | Written by the UI as `SIGCOM_<CONNECTION>_<FIELD>`; edit by hand for scripted deployments |
| Mappings / templates | `config/mappings/`, `config/templates/` | Safe to commit if they hold no secrets |
| Run output | `output/` | Run folders, logs and the ID cross-reference store `output/xref.db`; **back this up** |

Environment variables:

| Variable | Purpose |
|---|---|
| `SIGCOM_ALLOW_HOST` | The public host name that users type (for example `migration.example.com`). Without it the server returns *unexpected Host header* for anything except localhost |
| `SIGCOM_<CONNECTION>_<FIELD>` | Secrets for a connection, referenced from its YAML as `${VAR}` |

To provision connections without the UI, create the YAML under `config/connections/` with `${VAR}`
references and supply the variables through `.env` or the service environment.

## 5. Run as a service (Linux, systemd)

```ini
# /etc/systemd/system/sigcom.service
[Unit]
Description=Sigcom Migration Workbench
After=network.target

[Service]
User=sigcom
WorkingDirectory=/opt/sigcom
Environment=SIGCOM_ALLOW_HOST=migration.example.com
ExecStart=/opt/sigcom/.venv/bin/python -m sigcom serve --no-browser --port 8765
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

`sudo systemctl enable --now sigcom`. Windows: run the same command under NSSM or a scheduled task
set to "at startup".

## 6. Reverse proxy with authentication

The app listens on `127.0.0.1:8765`; the proxy terminates TLS, authenticates the user and forwards
the original `Host`. Nginx example with basic auth:

```nginx
server {
  listen 443 ssl;
  server_name migration.example.com;
  # ssl_certificate / ssl_certificate_key ...

  auth_basic           "Sigcom";
  auth_basic_user_file /etc/nginx/sigcom.htpasswd;     # or auth_request to your SSO

  location / {
    proxy_pass         http://127.0.0.1:8765;
    proxy_set_header   Host $host;
    proxy_read_timeout 300s;
  }
}
```

Set `SIGCOM_ALLOW_HOST=migration.example.com` in the service environment, otherwise requests are
refused.

## 7. Docker (optional)

A `Dockerfile` is included. It has not been exercised in every environment, so smoke-test it.

```bash
docker build -t sigcom .
docker run -d --name sigcom -p 127.0.0.1:8765:8765 \
  -e SIGCOM_ALLOW_HOST=migration.example.com \
  -v sigcom-config:/app/config -v sigcom-output:/app/output \
  -v /opt/sigcom/.env:/app/.env \
  sigcom
```

Publish the port on `127.0.0.1` only and keep the authenticating proxy in front.

## 8. Go-live checklist

1. Service account, network rules and firewall are in place; port 8765 is not reachable from outside.
2. The proxy enforces authentication and TLS; `SIGCOM_ALLOW_HOST` matches the public name.
3. `.env` has restrictive permissions (`chmod 600`) and is not in version control.
4. In **Connections**, every system shows *Connected*.
5. A rehearsal passed end to end on a small **Row limit**: Extract -> Transform -> Load (dry run)
   -> Load (live) -> Results.
6. Target system load features are ready (for Veeva: Record Migration Mode, triggers disabled where
   agreed; for Salesforce: automation and validation rules reviewed).
7. `output/` (including `xref.db`) and the staging database are backed up.
8. A rollback path is agreed. Loads write target IDs to the cross-reference, so loaded records can
   be identified and removed from the target if needed.

## 9. Operations

* **Logs:** each run writes a log and summary under `output/<run>/`; the service log goes to
  journald (systemd) or `docker logs`.
* **Upgrading:** `git pull && pip install -r requirements.txt`, restart the service. Hard-refresh
  the browser (Ctrl+F5) so it picks up the new UI.
* **Concurrency:** one migration run at a time per project folder; use separate working
  directories for parallel projects.
* **Troubleshooting**

| Symptom | Cause / fix |
|---|---|
| `unexpected Host header` | `SIGCOM_ALLOW_HOST` is not set to the name in the browser's address bar |
| Salesforce `INVALID_LOGIN` | Check *Login History*. *SOAP login requires Use Any API Client* means the user needs that permission; otherwise append the security token to the password |
| Postgres `password authentication failed` / wrong database name | The URL must be `postgresql+psycopg2://USER:PASSWORD@HOST:PORT/DBNAME`, with special password characters percent-encoded. Restart the service after editing `.env`, because the running process keeps the old value |
| Connection still shows an old state after upgrade | Restart the service and hard-refresh the browser |
| Extract "Replace" refuses a table | It only replaces tables an earlier extract created. Use **Delete table** on the page, then extract again |
