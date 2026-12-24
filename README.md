# Sigcom Migration Workbench

A configurable, config-driven migration workbench that moves data between **any source and any target
system**: CSV exports, SQL databases, Salesforce, Veeva Vault and any REST/JSON CRM. Connect two
systems, map the fields (with automatic matching), rehearse with a dry run, then load - from a
web UI or the command line.

Connections and field mappings live in YAML, so analysts can adjust them without touching Python.

```bash
pip install -r requirements.txt
python -m sigcom serve          # opens http://localhost:8765
```

On Windows, double-click **SMW.exe** (or the Desktop shortcut made by `Create-Desktop-Shortcut.ps1`) to run it with no terminal window; it opens the browser, and a second click just reopens the page. Administrators can stop it from the **⏻ Quit** button in the top bar (or the account menu); the **▤ Log** button next to it shows the server log live (sign-ins, job start/finish, warnings and errors), and the same messages go to `output/smw-server.log`.

## Deploying

See **[docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)** for requirements, configuration, running as a service, the authenticating reverse proxy that is mandatory (the UI has no login), a Docker option, the go-live checklist and troubleshooting.

## Connectors

| Connector | Source | Target | Notes |
|---|:-:|:-:|---|
| **Files (CSV, TXT, fixed-width)** | yes | yes | Folder of CSV, TSV, pipe / semicolon delimited or fixed-width files (optionally `.gz`). Target mode writes CSV files and supports upsert/update in place. Replaces the older *CSV files* type, which still works for saved connections. |
| **SQL database** | yes | yes | Anything SQLAlchemy supports: PostgreSQL, MySQL/MariaDB, SQL Server, Oracle, SQLite. Source = table, view or any `SELECT`. Target = insert / upsert / update into an existing table (or auto-create). |
| **Salesforce** | yes | yes | REST API. Source reads an sObject or any SOQL query (relationship columns such as `RecordType.Name` work). Target uses sObject Collections (200/call) for create, update and external-ID upsert. Auth: access token, or OAuth client credentials / password flow. Tick **Load with Bulk API 2.0** on the connection for large loads: each batch (default 10,000 rows) becomes one asynchronous bulk job. |
| **Veeva Vault** | yes | yes | Source reads an object or any VQL `SELECT` (paged). Target: bulk object create / upsert (`idParam`) / update in 500-record batches, Record Migration Mode, No-Triggers, API access token or username/password, burst-limit throttling, metadata + picklist validation. |
| **Generic REST API** | yes | yes | Any JSON API (HubSpot, Dynamics 365, Zoho, Pipedrive ...). You describe base URL, auth, paging (next-URL / page / offset), the records path and how create/update calls look - no code. |
| **Amazon S3** | yes | yes | Files in a bucket (also S3-compatible storage such as MinIO via *Custom endpoint*). Credentials: access key + secret, or leave empty to use the machine's AWS profile / environment / IAM role. Needs `pip install boto3`. |
| **Azure Blob Storage** | yes | yes | Files in a container (ADLS Gen2 accounts work too). Auth: connection string, or account name + key / SAS token. Needs `pip install azure-storage-blob`. |
| **Google Cloud Storage** | yes | yes | Files in a bucket. Auth: path to a service-account key file, or leave empty for Application Default Credentials. Needs `pip install google-cloud-storage`. |
| **SFTP / file server** | yes | no | CSV manifests and the documents to load (see [Documents and attachments](#documents-and-attachments)). Needs `pip install paramiko`. |
| **Snowflake** | yes | yes | Tables and views through account, user, password, warehouse, database and schema. Also works as the staging database. Needs `pip install snowflake-sqlalchemy`. |
| **Databricks** | yes | yes | SQL warehouse tables through server hostname, HTTP path and a personal access token. Also works as the staging database. Needs `pip install databricks-sql-connector`. |

Need another system? Write one class and `@register_connector` it (see
[Adding a connector](#adding-a-connector)).

Database drivers are separate installs: `psycopg2-binary` (PostgreSQL), `pymysql` (MySQL),
`pyodbc` (SQL Server), `oracledb` (Oracle). SQLite needs nothing.

**Cloud storage connectors (S3 / Azure / GCS).** As a **source** they list the files under the connection's *Folder (prefix)* and read `.csv .tsv .txt`, `.json` (a list of objects), `.jsonl/.ndjson` and `.parquet` (needs `pip install pyarrow`), each optionally gzipped (`.gz`). Nested JSON values are stored as JSON text. As a **target** they write one `csv` (default) or `jsonl` file per object, replacing it or appending (*Overwrite files on first write*). The cloud SDKs are optional: `pip install -r requirements-cloud.txt` (or just the one you use); SMW starts without them and says which package is missing. Files are downloaded to a temp file before reading, so very large files need local disk space.

## Features

| Area | What you get |
|---|---|
| Web UI | Add and test connections, build mappings with **auto-match**, validate / load with a live log, browse every run's files |
| Mapping | One YAML per object: field -> field, multi-column fields, constants, defaults, required flags, validation rules; each mapping can use its own source and target connection |
| Transforms | 25+ built-ins (picklist/value maps, multi-select, dates, UTC datetimes, numbers, booleans, phone, email, HTML strip, regex, concat, template ...) plus your own via `@register` |
| Relationships | Source ID -> target ID cross-reference (SQLite) for lookups; **deferred second pass** for self-references such as `Account.ParentId` |
| Resilience | Re-auth on session expiry, exponential back-off, throttling, no blind retries for non-idempotent creates, circuit breaker, `--resume` |
| Data quality | Filters, duplicate-key detection, case-insensitive headers (Salesforce sources also get 15 -> 18-char ID normalisation) |
| Audit | Per run: transformed / rejected CSVs, JSON summary, log, row-count reconciliation, ID cross-reference export, load-ready CSVs, and **target-generated** success + error reports (read back from the target, never rebuilt from the local payload) |
| Safety | `validate --remote` checks fields, editability, uniqueness and picklist values against the target's metadata; dry runs never write to the target or the real xref; live runs need explicit confirmation |

## Extraction filters, files, Vault file staging

- **Row and column filters on Extract.** Pick columns and add row filters (equals, in, contains, starts/ends with, >, <, blank...). For SQL sources, text-column filters and the column list are pushed into the source `SELECT`, so unneeded data is never read; other filters are applied while streaming. **Preview rows** shows a sample before anything is written.
- **Custom query.** SQL, Snowflake, Databricks, Salesforce (SOQL) and Vault (VQL) sources accept a query instead of an object. Trailing `;` is tolerated; multiple statements are refused.
- **Files.** One *Files (CSV, TXT, fixed-width)* connection type (`flatfile`) reads CSV, TSV, TXT, pipe/semicolon/custom delimited and fixed-width files (optionally `.gz`) from a folder, with delimiter auto-detection, header/skip-row/comment options and encoding choice, and writes result files as CSV.
- **Veeva Vault loads go through the file staging server.** By default (`load_method: file_staging`) each batch is uploaded as a CSV to the Vault File Staging Server (`staging_folder`, default `/smw/<object>/`) and a Vault Loader job loads it from there, with Record Migration Mode / no-triggers passed to the Loader. The files stay on the staging server as an audit trail unless `keep_staged_files` is off. `load_method: direct_api` sends records straight to the object API instead.
- **Grouped connection types.** The *Add connection* picker and the Connections page are grouped into business applications, databases & warehouses, files & cloud storage, and APIs.
- **API burst limits.** Vault calls share one pause when the burst budget runs low, honour `Retry-After` on 429, and can be capped with `max_calls_per_sec`. Object metadata is cached and success-report read-back is batched (100 ids per query).
- **LOV transforms** (`picklist`, `value_map`, `multi_picklist`) prepare their lookup tables once per chain instead of per row, with identical output.

## The web UI

```bash
python -m sigcom serve [--port 8765] [--no-browser]
```

1. **Connections** - pick a type, fill the form, *Save & test*. Secrets (tokens, passwords,
   database URLs) are written to `.env`; the saved YAML only holds `${VAR}` references.
2. **Mappings -> New mapping** - choose source connection + object and target connection + object,
   then **Load fields & auto-match**. Columns are paired by normalised name (`Billing_City` ==
   `billing_city__c` == `BillingCity`), type-based transforms are suggested, required target
   fields that need a human decision are listed. Refine in the grid, or switch to raw YAML.
3. **Run** - *Validate*, *Validate against target*, *Show plan*, then *Load*
   (asks you to type `yes`, names the target systems). The log streams live.
4. **Results** - every run folder with its summary table; preview or download any output file.

### Database staging (extract -> transform in SQL -> load -> results tables)

Any **SQL database** connection (PostgreSQL, MySQL, SQL Server, Oracle, SQLite) can be the staging area:

The pipeline works with two tables: the **Extract table** (`stg_*`, raw source values) and the **Load table** (`inj_<target object>`, one column per target field holding the final transformed values).

1. **Extract** (UI: *Extract*) - copy source data into the Extract table.
2. **Transform** (UI: *Transform*) - build the Load table from the Extract table with **Visual rules** (source column, fixed value or ƒx conversions per target field), with **SQL** (`CREATE TABLE ... AS SELECT`) or with a **stored procedure** (created and called from the page). *Generate from rules* writes the equivalent SQL or procedure, and the page shows whether the script is still in sync with the field rules. Rows failing a rule are written to `<load table>_rejects` with the reason.
   Use **Save…** / **Open saved…** at the top of the Transform page to keep a whole setup (tables, target, field mapping with its ƒx conversions, SQL and procedure) under a name and reopen it later; saved setups are files in `config/transformations/` and are shared by everyone who signs in.
3. **Load** (UI: *Load*) - send the Load table to the target object; its columns already match the target fields.
4. **Results** - every live load writes each row's outcome back onto the same Load table (see below), so one table per object holds the data and what happened to it, for create, upsert and update alike. The files of every run (transformed CSV, rejects, target success and error reports) are under *Results*; tables, outcomes and the activity log are under *Reports*. (Optional, for scripts: set `run.results_connection` in `sigcom.yaml` to also keep separate `<mapping>_load_ready/_success/_errors` tables.)

**Per-row status columns.** Every Extract table also gets `_row_id` (row number in the source), `_extract_status`
(`success` / `failed`), `_extract_error` and `_extracted_at`; a source row that cannot be read is kept and marked
`failed` instead of being dropped. After a **live** load, the outcome of each row is written back to the Load table
it was read from (matched on the source key): `_load_status` (`success` / `failed`), `_target_id`, `_load_error`,
`_load_run_id` and `_loaded_at`. Dry runs write nothing back.

**Reports** (UI: *Reports*, separate from *Results*). Pick *Extract*, *Load* or *Activity*, then filter by database, date
range, status, run type and search, and download the current view as **Excel (.xlsx)** or **CSV**. *Extract* opens on
the actual rows of the most recent extract table (type another table name in the search box, or clear it for a summary
of all extract tables); *Load* has one row per run and Load table, read from the `_load_status` / `_load_run_id` columns;
*Activity* is the audit trail of who signed in and who ran what.

Extract, Transform and Load each show whether their table exists and offer **Delete table** (and **Create empty table** on Transform) so a table can be reset and recreated at any time.

**Naming convention** (the Extract and Load pages suggest these automatically; you can edit them):

| What | Pattern | Example |
|---|---|---|
| Staging table (Extract) | `stg_<system>_<object>` | `stg_sf_account`, `stg_vault_product_v` |
| Load table (built in Transform) | `inj_<target object>` | `inj_account_v` |
| Load mapping (Load) | `<table>_to_<target object>` | `stg_sf_account_to_account_v` |
| Result tables | `<mapping>_load_ready` / `_load_success` / `_load_errors` | `stg_sf_account_to_account_v_load_errors` |

### Transform builder (the **ƒx** button on every field row)

Build a field's transform chain without writing YAML, and **test it on a sample value** - the result
of every step is shown live.

| Step | What it does |
|---|---|
| **Date: change format** | Source format -> target format (`DD/MM/YYYY` -> `YYYY-MM-DD`, ...). Presets or any custom `strftime` pattern. |
| **Date-time: change format / time zone** | Parse a date-time, treat it as a source time zone, convert to a target time zone and format (UTC ISO-8601 by default). |
| **Split text: take one part** | `Smith, John` split on `,` -> part 2 -> `John`. Counts from the end too; choose what happens when the part is missing. Use two field rows on the same source column to split one column into two target fields. |
| **Substring** | Cut by character position and length. |
| **Value list (LOV) mapping** | Reads the **distinct source values** (with row counts) and the **target picklist values**, then lets you map each source value to a target value (auto-match by name, default value, keep, or reject unmapped). |
| Replace, prefix, suffix, truncate, trim, case, strip HTML ... | Plus any other registered transform as an *Advanced* step. |

### Field Explorer and field-map check

* **Field Explorer** - pick any saved connection and object to see every field's **API name, label,
  type, length, required, unique, read-only and picklist** flags. Open a source and a target side
  by side; copy the API names with one click.
* **Check field map** (Field Mapping step) - compares each mapped field with the **live** field lists
  of both systems: missing source columns or target fields, read-only targets, type mismatches
  (e.g. text -> date without a date transform), length overflows, and **required target fields
  that have no source** (one click adds them).

### Templates (reuse a mapping)

**Save as template** (mapping editor or *Mappings* list) stores the objects, field map,
transforms and value-list maps under `config/templates/`. Start a new mapping from one with *Start
from template* (or **Use** on the Templates page); **Export** gives a plain mapping YAML and
**Import YAML** loads one back. Connections that do not exist on this machine are flagged so you can
pick your own.

The server listens on `127.0.0.1` only, rejects non-loopback `Host` headers, and requires an
`X-Sigcom-UI` header on every write. Users **sign in** with local accounts (the first visit creates the
administrator; admins add users under *Users*). Passwords are stored as salted scrypt hashes in
`config/users.json` (gitignored); every sign-in, user or connection change and job is recorded in
`output/audit_log.jsonl` and shown under *Results → Activity*. People sign in with their username **or** their email address; an email can belong to one account only. Admins manage people under *Users* (name, email, role, enable/disable, reset password with "must change at next sign-in", per-user activity); everyone has a *My account* page (profile, password, own recent activity) and a welcome strip on the Pipeline home. Sign-in is not encryption: still keep it on
`127.0.0.1`, an SSH tunnel or an HTTPS reverse proxy.

## Project layout

```
sigcom_migration_tool/               # project folder
├── sigcom/                          # the tool
│   ├── cli.py / __main__.py         # command line:  python -m sigcom <command>
│   ├── connectors/                  # csv_files, sql, salesforce, vault, rest + base classes/registry
│   ├── web/                         # server.py (API), jobs.py (background runs), static/index.html (UI)
│   ├── config.py                    # settings + mapping loading & validation
│   ├── hub.py                       # builds connectors, resolves a mapping's source and target
│   ├── pipeline.py                  # orchestration per object, deferred pass
│   ├── transformer.py / transforms.py   # row -> target record, transform library
│   ├── loader.py                    # batching, raw target response capture, circuit breaker
│   ├── mapping_builder.py           # auto-match + mapping YAML round trip
│   ├── validation.py                # local + remote pre-flight checks
│   ├── reports.py / loader_export.py / reporting.py   # target reports, load-ready CSVs, run summary
│   └── xref.py                      # SQLite source ID -> target ID store
├── sigcom_cli.py                    # launcher: python sigcom_cli.py serve
├── config/
│   ├── sigcom.yaml                  # connections, defaults, paths, run options
│   ├── connections/                 # connections saved by the UI (one YAML each, no secrets)
│   └── mappings/                    # one YAML per object (created by the UI)
├── .env                             # local secrets (gitignored; the UI writes here)
```

## Setup

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                    # optional: the UI fills it in for you
```

Requires Python 3.9+.

### Connections

The project ships with **no pre-configured systems**. Add your source and target (any type, any
credentials) on the UI's **Connections** page, or define them by hand under `connections:` in `config/sigcom.yaml`
(a file in `config/connections/NAME.yaml` overrides a same-named entry). Write secrets as
`${VAR}` and put the value in `.env`:

```yaml
connections:
  legacy_crm:
    type: sql
    url: ${LEGACY_CRM_URL}            # postgresql+psycopg2://user:pass@host/db
  sf_prod:
    type: salesforce
    login_url: https://acme.my.salesforce.com
    client_id: ${SF_CLIENT_ID}
    client_secret: ${SF_CLIENT_SECRET}
  veeva_rim:
    type: veeva_vault
    dns: ${VAULT_DNS:-myvault.veevavault.com}
    api_token: ${VAULT_API_TOKEN}     # preferred; username/password is the fallback
defaults:
  source: legacy_crm
  target: veeva_rim
```

A mapping uses `defaults` unless it sets `source_connection` / `target_connection`, so one
project can migrate Salesforce -> Vault for one object and a database -> Salesforce for another.

**Veeva Vault authentication:** when `api_token` is set the client sends
`Authorization: Bearer <token>` and skips login. If Vault rejects the token and a
username/password is configured it falls back to `POST /api/{v}/auth`; otherwise it stops with a
clear error. Tokens are single-Vault and expire (up to 90 days) - rotate in `.env`.

## Command line

```bash
python -m sigcom connections --test veeva_rim   # list / test connections
python -m sigcom validate                       # 1. mappings, transforms, source columns
python -m sigcom validate --remote              # 2. compare with the target's metadata & picklists
python -m sigcom plan                           # 3. confirm load order / dependencies
python -m sigcom run --dry-run                  # 4. transform only -> review output/<run>/
python -m sigcom run                            # 5. live load (asks for confirmation)
python -m sigcom run --resume                   # 6. fix rejects/failures, re-run the rest
python -m sigcom reconcile                      # 7. source vs xref vs target counts
python -m sigcom export-xref                    # 8. ID map for downstream loads / sign-off
python -m sigcom export-loaders                 # 9. load-ready CSVs (also saved automatically)
python -m sigcom success-report                 # 10. success report, read back from the target
python -m sigcom error-report                   # 11. error report from the target's own responses
```

Useful options: `--objects account,contact`, `--yes` (no prompt, for schedulers), `-v` (debug),
`--settings path/to/prod.yaml` (one settings file per environment).

Exit codes: `0` clean, `1` finished with rejected/failed rows, `2` configuration error,
`3` aborted (circuit breaker, API error, Ctrl-C).

### Output per run (`output/<run_id>/`)

| File | Contents |
|---|---|
| `<obj>_transformed.csv` | Exact payload sent to the target |
| `<obj>_rejected.csv` | Source rows that failed filters/transforms/validation, with the reason |
| `<obj>_target_success.csv` | **Target-generated** success report: every accepted record read back from the target |
| `<obj>_target_errors.csv` | **Target-generated** error report: the target's own error type, field and message |
| `<obj>_results.jsonl` | Raw target responses, one JSON line per row, written after every batch (the source for the two reports above; older runs have `_results.json`) |
| `progress.json` | Live checkpoint of the load: rows sent / ok / failed, rows per second |
| `<obj>_deferred_*.csv` | Payload and results of the second (self-lookup) pass |
| `loaders/*.csv` | Load-ready CSVs of everything the target accepted (for bulk-import tools) |
| `run_summary.json`, `migration.log` | Counts per object (with a balance check) and full log |

Every source row lands in exactly one bucket: *Filtered, Dupes, Rejected, Skipped* or *Ready*,
and *Ready* splits into *Loaded* or *Failed* - so counts always reconcile. Reports that need a
read-back (`_target_success.csv`) are skipped for targets that cannot read records back.

> Runs made by older versions keep their old file names (`*_veeva_success.csv`,
> `*_vault_results.json`). They are still browsable in the UI; re-run to regenerate the new reports.

### Loading large volumes

Rows are sent in batches (`run.batch_size`, capped by what the target accepts per request; also
capped by `max_batch_bytes`). Results are written to disk after every batch, so memory stays flat
and an interrupted run keeps everything it finished (`--resume` skips those rows). Settings under `run:`

| Setting | Default | Effect |
|---|---|---|
| `workers` | `1` | Batches sent to the target at the same time (1-32). Results, resume data and stop rules still apply in order; keep it within what the target's API limits allow |
| `max_requests_per_sec` | `0` (off) | Cap on API calls per second to one target, shared by all workers (a smooth rate, so the target's 429 throttling is rarely hit) |
| `max_error_percent` | `0` (off) | Stop the load when more than this % of rows sent were rejected (checked once `error_check_min_rows`, default 100, rows were sent) |
| `max_errors` | `0` (off) | Stop after this many rejected rows |
| `max_consecutive_failed_batches` | `3` | Stop after this many batches in a row that failed completely |
| `retry_attempts` | `3` | Retries with back-off for a batch that failed with a temporary error (upsert/update only - a retried `create` could duplicate records) |
| `readback_max` | `5000` | Cap on records read back per object for `_target_success.csv` (one API call each; `0` = all). The full source-id -> target-id list is always in `_load_success` |

A batch the target rejects outright is split in half until the bad rows are isolated, so one bad
record does not fail its neighbours. In the web UI, a running load shows live progress and a
**Cancel job** button (stops after the current batch; rows already sent stay loaded and recorded).

**Salesforce Bulk API 2.0.** With `bulk: true` on the Salesforce connection, every batch is one asynchronous
bulk job (create job, upload CSV, wait, read per-row results) instead of dozens of REST calls, which is how
Salesforce expects loads of hundreds of thousands of rows. Rows per job: `bulk_batch_size` (default 10,000).
Salesforce does not return bulk results in submission order, so each result is matched back to the row it
echoes. A blank value leaves a field unchanged and a null is sent as `#N/A`. Combine with `workers` to run
several jobs at once (mind Salesforce's concurrent-job limits).

**Veeva Vault file staging + Loader.** With `load_method: file_staging` (the default; older connections with
`bulk: true` mean the same), every batch is uploaded to the Vault File Staging Server and loaded from there by
one Vault Loader job (upload, start the load, poll the job, read the success and failure logs). Batches over
the 50 MB one-shot upload limit are split into several files. Rows per job:
`bulk_batch_size` (default 10,000). Results are paired to rows by the log's row number when it has one, and
by order only when one of the two logs is empty; anything that cannot be matched is reported as a failed row
rather than guessed. This path has been tested against a simulated Vault only - run a small load in a sandbox
first and compare the Loader logs.

### Documents and attachments

A document load is a normal Extract -> Transform -> Load run where each row describes one file and the Load uploads it.
The file bytes never go through the staging database: the target downloads each file from where it lives, uploads it,
checks it arrived intact and deletes its temporary copy.

1. **Where the files are.** Add a connection to the place that holds them: S3, Azure Blob, Google Cloud Storage,
   **SFTP / file server** (`paramiko`), or a folder (the *CSV files* connection, local or network path).
2. **Manifest.** On Extract pick that connection and the object **`@files`**: one row per file with `path`, `name`,
   `extension`, `folder`, `size_bytes`. Or extract your own manifest CSV / table (file path plus the metadata and parent
   record id for each file).
3. **Transform.** Build the load table with one column per target field. The file column holds the file's path,
   relative to the files connection's folder.
4. **Target connection.** Set *Documents: read files from connection* to the files connection (and *max file size*).
   - **Salesforce Files:** target object `ContentVersion`. Map the path to `VersionData`, a name to `Title` /
     `PathOnClient` (defaults to the file name) and the parent record id to `FirstPublishLocationId` (this links the
     file to the record). Map `ContentDocumentId` to add a new version of an existing file. After each upload the MD5
     checksum Salesforce computed is compared with the source file; a mismatch fails the row and names the new id.
     Classic **`Attachment`** works too (`Body` = path, `ParentId`), limited to what base64 JSON allows.
   - **Veeva Vault:** target object `documents`. Map the path to `file` and the metadata to `name__v`, `type__v`,
     `subtype__v`, `classification__v`, `lifecycle__v`, ... The MD5 checksum is sent so Vault rejects a damaged upload.
5. **Run.** Uploads are one per record in batches of 10 (so progress, retry and cancel stay responsive); raise
   `workers` to upload several at a time. Rejects, missing files and checksum failures are listed per file in
   Results, and a re-run with *resume* skips files already loaded.

Limits: create only (no in-place update of an existing document); a file must fit in memory when it is uploaded,
hence the *max file size* setting (default 250 MB); rendition and version-history migration, and Vault bulk
document loading through file staging, are not included. These loads have been tested against simulated systems
only - run a few files in a sandbox first.

**Changed rows only (incremental extract).** On the Extract page, in *Append* mode, enter a modified-at column
(for example `SystemModstamp`, `LastModifiedDate` or `updated_at`). The extract then pulls only rows whose value
is newer than the newest one already in the table. SQL and Salesforce sources filter at the source; other
sources filter while reading. The comparison is chronological for dates and numeric for numbers. Rows
changed in the very same millisecond as the last one extracted may be skipped, and deletions at the source are
not detected.

## Mapping reference

```yaml
name: contact                    # mapping name (used in lookups and --objects)
source_connection: legacy_crm    # optional - defaults.source
source_object: customers         # table / CSV file / endpoint / query
source_key: cust_id              # unique id column of the source
target_connection: crm_target    # optional - defaults.target
target_object: contacts
operation: create                # create | upsert | update (the target must support it)
# external_id_field: external_id__v  # required for upsert: target field holding the source key
load_order: 20                   # lower loads first; parents before children
batch_size: 250                  # optional override (capped at the target's own limit)
enabled: true
filters:
  - {field: IsDeleted, op: not_in, values: ["true", "1"]}
fields:
  - source: AccountId            # string or list of columns
    target: organization_ref
    transforms: [trim]           # applied in order
    default: null                # used when blank after transforms
    required: true               # blank -> rejected
    lookup: {object: account, on_missing: error, deferred: false}
    validate: {max_length: 128, pattern: "...", allowed_values: [...]}
  - target: status__v
    constant: active__v
```

`source_file` is still accepted as an alias of `source_object`. Filter ops: `equals`,
`not_equals`, `in`, `not_in`, `is_blank`, `not_blank`, `regex`. Source values are always strings
(a database date becomes ISO text), so the same transforms work on every source.

**Keys:** source keys are only whitespace-trimmed, so a natural key (a hash, a UUID, a 15/18-character
code) is never rewritten. The Salesforce connector alone converts 15-character record IDs to 18 characters.

### Built-in transforms

| Transform | Example | Notes |
|---|---|---|
| `trim`, `collapse_spaces`, `upper`, `lower`, `title` | `[trim, title]` | |
| `truncate` | `{truncate: 128}` | use `validate.max_length` to reject instead |
| `prefix`, `suffix` | `{prefix: "SF-"}` | |
| `replace`, `regex_replace` | `{regex_replace: {pattern: "\\s+", repl: " "}}` | |
| `strip_html` | | rich-text fields |
| `null_if`, `default` | `{null_if: ["N/A", "Unknown"]}` | |
| `concat`, `coalesce`, `template` | `{template: "{FirstName} {LastName}"}` | combine several columns |
| `sf_id_18` | | 15 -> 18 char Salesforce IDs (available when the Salesforce connector is used) |
| `boolean` | `{boolean: {true_values: [Y]}}` | checkbox -> true/false |
| `number`, `integer` | `{number: {decimals: 2, decimal_separator: ","}}` | strips currency/thousands |
| `date` | `{date: {input_formats: ["%d.%m.%Y"], output_format: "%d/%m/%Y"}}` | -> `YYYY-MM-DD` unless `output_format` is set |
| `datetime` | `{datetime: {assume_timezone: Europe/Berlin, output_timezone: UTC, output_format: "%Y-%m-%d %H:%M"}}` | -> UTC `YYYY-MM-DDTHH:MM:SS.000Z` by default |
| `split` | `{split: {delimiter: ",", part: 2}}` | 1-based part, negative counts from the end; `on_missing: null / error / keep` |
| `substring` | `{substring: {start: 1, length: 3}}` | 1-based start, optional length |
| `picklist` / `value_map` | `{picklist: {map: {...}, default: other__c}}` | unmapped values reject unless `default`/`passthrough` |
| `multi_picklist` | `{multi_picklist: {map: {...}}}` | `A;B` -> `a__c,b__c` |
| `email` | `{email: {on_invalid: "null"}}` | lower-case + validate |
| `phone` | `{phone: {min_digits: 10, keep_extension: true}}` | |

### More transforms (all available in the ƒx builder)

| Transform | Example | What it does |
|---|---|---|
| `pad` | `{pad: {width: 6, char: "0"}}` | Fixed-width values (`42` -> `000042`) |
| `regex_extract` | `{regex_extract: {pattern: "ORD-(\d+)"}}` | Keep the part of the text inside a pattern group |
| `keep_only`, `remove_chars` | `{keep_only: {set: digits}}` | Strip everything except / delete listed characters |
| `ascii_fold`, `slug` | | Remove accents; make a URL-style slug |
| `mask`, `hash` | `{mask: {keep_last: 4}}` | Hide or pseudonymise sensitive values |
| `json_get` | `{json_get: {path: "address.city"}}` | Read a value out of JSON text |
| `math`, `round` | `{math: {op: multiply, by_column: qty, decimals: 2}}` | Arithmetic with a number or another column; rounding |
| `date_add`, `date_part`, `date_diff` | `{date_diff: {unit: years}}` | Shift a date, take year/month/weekday, or compute an age / a difference between two columns |
| `now`, `uuid` | `{now: {format: "%Y-%m-%d"}}` | Generators for fields with no source: give the field `constant: ""` (the UI does this for you) |
| `conditional` | `{conditional: {rules: [{when: {column: country, op: equals, value: DE}, then: Germany}], else: Other}}` | If / then rules on this value or any column; `all` / `any` groups; `then_column` copies another column |
| `lookup_file` | `{lookup_file: {path: codes.csv, key_column: code, value_column: name}}` | Translate values with a two-column CSV you maintain outside the mapping |
| `expression` | `{expression: "upper(left(first, 1)) + '. ' + last"}` | A small formula language over column names and `value` |

**Formulas** are evaluated by a restricted interpreter: only column names, the current `value`, arithmetic,
comparisons, `a if test else b`, string slices and the built-in functions (`upper`, `left`, `substr`, `replace`,
`num`, `round`, `if_else`, `is_blank`, `coalesce`, `pad_left`, `split_part`, `regex_match`, `col('Odd Name')` ...).
There is no file, network or attribute access, so a formula cannot run arbitrary code. Column values are text,
so wrap numbers in `num()`.

### Custom transforms

```python
# my_transforms.py  (listed in config/sigcom.yaml -> run.custom_transform_modules: [my_transforms])
from sigcom.transforms import register, TransformError

@register("territory_code", elementwise=True)
def territory_code(value, arg, ctx):
    region = ctx["row"].get("billingstate")          # other columns, lower-case names
    ...
    return f"{region}-{value}"
```

Then use `transforms: [territory_code]` in any mapping.

### Adding a connector

```python
# my_connectors.py  (listed in config/sigcom.yaml -> run.custom_connector_modules)
from sigcom.connectors import TargetConnector, param, register_connector

@register_connector
class MyCrm(TargetConnector):
    type, label, kinds = "my_crm", "My CRM", ("target",)
    max_batch_size = 100
    params = [param("base_url", "Base URL", required=True), param("token", "Token", "password")]

    def test(self): ...                                  # raise ConnectorError on failure
    def write_records(self, object_name, records, operation, id_param=None):
        # return one result per record, same order:
        # {"responseStatus": "SUCCESS"|"FAILURE", "data": {"id": "..."}, "errors": [{"type","message","field"}]}
```

Sources implement `open(object_name)` returning a reader with `headers` and `rows()`. The UI form,
`connections --test`, auto-match and validation all pick the new connector up automatically
(optional: `list_objects`, `describe_object`, `get_object_metadata`, `get_record`, `count_records`).

## Recommendations for a mid-level migration

1. **Use upsert with an external ID** on every object (a unique field holding the source key).
   Re-runs become idempotent and the target can be re-loaded safely.
2. **Load order**: reference data -> parents -> children -> junction objects -> activities.
   `plan` shows the order; config validation refuses lookups to objects that load later.
3. **Export with full relationship columns** when the source is a CSV (18-char IDs, UTF-8,
   `RecordType.Name`, `Owner.Email`) - or use a SOQL / SQL query as the `source_object` instead.
4. **Picklists are the #1 failure cause** - build maps with the business, run `validate --remote`,
   and keep unmapped values rejecting (no `default`) until mapping sign-off.
5. Do at least two full **mock loads** into a sandbox: dry-run -> load -> reconcile -> fix.
6. Keep `xref.db` per environment (point `paths.xref_db` at e.g. `output/prod_xref.db`) and back it
   up; later delta loads and child objects depend on it.
7. Turn on `no_triggers` (Vault) only if the admin confirms which triggers/actions are safe to skip.
8. For **delta / cut-over loads**, export only records modified after the full-load extract;
   upsert updates existing and creates new records.
9. Documents/attachments (`ContentVersion`, Vault documents) need file-staging APIs and are out of
   scope for this object loader.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `missing columns used by mapping` | Column names differ from the YAML (case does not matter); for SQL/SOQL check the SELECT list |
| `no migrated 'account' record for source id ...` | Parent was rejected/failed or not loaded yet - fix the parent, then `run --resume` |
| `Table or view 'x' not found` | SQL source/target: name must exist in the connection's schema |
| `Cannot create database engine` | Install the database driver (see Connectors) or check the URL |
| `... does not support operation 'upsert'` | The target connector cannot upsert - use `create`/`update` or another target |
| Whole batch fails with duplicate errors | Duplicate external IDs in a batch - the tool de-duplicates source keys; check other unique fields |
| `INSUFFICIENT_ACCESS` / `OPERATION_NOT_ALLOWED` | Target permissions (Vault: Record Migration permission for migration mode) |
| `Vault API access token was rejected or has expired` | Generate a new token in Vault (user profile > API tokens), update `VAULT_API_TOKEN` in `.env` |
| `PARAMETER_REQUIRED` / `INVALID_DATA` | Required target field not mapped or value format wrong - see `*_target_errors.csv` |
| Circuit breaker aborts | 3 batches in a row failed completely: systemic issue (object name, permissions) |
| UI shows `Host header` / `403` | Open it as `http://localhost:<port>`; other host names are refused on purpose |
