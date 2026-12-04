# export-s3-checker

Give it one S3 path (a bucket, or a bucket/folder) that holds a client's exports. It finds every exporter's output inside that path, in the layout each exporter delivers, and writes a CSV report with one row per tool:

| Column | Meaning |
|---|---|
| `start_date` | Date of the oldest record, as dd/mm/yy (oldest call, ticket, message, repo...) |
| `end_date` | Date of the newest record, as dd/mm/yy |
| `files` | Number of S3 objects in the tool's export |
| `total_size` / `total_bytes` | Total size of those objects |
| `records` / `record_unit` | Number of records in the tool's own unit (calls, tickets, messages...) |
| `dates_from` | Which field the dates come from |
| `notes` | Extra details: runs not counted, sites or accounts found, errors |

Two more rows close the report: `other` (files in the path that no known exporter wrote) and `total` (everything under the path). A tool that isn't in the path still gets a row, with `no export found in this path`.

It only reads from S3. It never changes or deletes anything.

## Supported tools

| Tool | Exporter | Found by | Unit | Start and end dates come from |
|---|---|---|---|---|
| `frejun` | [lh2-ai/FreJun-data-exporter](https://github.com/lh2-ai/FreJun-data-exporter) | `.../raw/calls/<YYYY-MM>/page-NNNN.json` | calls | `call_start_time` of every call |
| `hubspot` | [lh2-ai/hubspot-export](https://github.com/lh2-ai/hubspot-export) | `.../<RUN_ID>/_state/<step>.json` | CRM records | `createdAt` of every record in `crm/objects/*/records/part-*.jsonl.gz` |
| `jira` | [lh2-ai/jira-exporter](https://github.com/lh2-ai/jira-exporter) | `.../<host>/issues/<PROJECT>/<KEY>.json` | tickets | `created` column of `<host>/issues.csv` (falls back to the ticket files) |
| `slack` | [lh2-ai/slack-exporter](https://github.com/lh2-ai/slack-exporter) | `channels.json` and `users.json` in the same folder | messages | Day file names `<channel>/YYYY-MM-DD.json` |
| `razorpay` | [lh2-ai/razorpay-exporter](https://github.com/lh2-ai/razorpay-exporter) | `.../<key id>/<entity>/<YYYY-MM>.jsonl` | records | `created_at` in each entity's oldest and newest month file, and in `all.jsonl` |
| `github` | [data847/migration-downloader](https://github.com/data847/migration-downloader) | `.../<run>/manifest.json` next to `*.tar.gz` or `check-report.json` | repos | Repo `created_at` (start) and last `pushed_at` (end), from `extras/<repo>/repo-metadata.json`, or from inside the archive if that file is missing |

The folder names around these don't matter: `jira-exports/`, `razorpay-exports/`, `slack/`, `migration-downloader/` or anything else, at any depth.

Timestamps that carry a time zone are converted to UTC before taking the date. FreJun's call times have no time zone and are used as FreJun gives them (IST).

### Things to know per tool

- **HubSpot**: each run (`hubspot/<RUN_ID>/`) is a full snapshot. Only the newest run is counted, so files are not counted twice. Older runs are listed in `notes` with their file count and size. A run without `_manifest.json` is flagged as still running or stopped early.
- **Jira**: one location can hold several Jira sites (one `<host>/` folder each). They are added together and listed in `notes`.
- **Slack**: the message count comes from the export's `summary.json`. If that file is missing, the checker counts the messages in every day file, which takes longer.
- **Razorpay**: one location can hold several key IDs (`rzp_live_...`, `rzp_test_...`). They are added together and listed in `notes`. `settlement_recon` is left out of the dates because its months are request months, not record dates.
- **GitHub**: a repo is counted once even if it appears in several runs. When a repo has no `repo-metadata.json` (the exporter's extras were off), the checker streams its archive until it finds the repo details. For big repos this downloads part of the archive. GitHub's archive has no last-push date, so for such a repo the end date uses its creation date.
- **Files and size** include everything under the tool's folder: data, logs, state files and CSV copies.

## Setup

1. Copy the example settings and set the S3 path:

   ```bash
   cp .env.example .env
   ```

   ```dotenv
   S3_URI=s3://my-bucket/client-a
   ```

   S3 access points work too: `s3://arn:aws:s3:<region>:<account>:accesspoint/<name>/<folder>`.
   To check several paths in one report, separate them with commas.

2. Build the image:

   ```bash
   docker build -t export-s3-checker .
   ```

3. Make a folder for the reports:

   ```bash
   mkdir -p reports
   ```

## Running

### On EC2 (with an instance role)

`--network host` lets the container reach the instance role's credentials.

```bash
docker run --rm --network host --env-file .env --user "$(id -u):$(id -g)" -v "$PWD/reports:/out" export-s3-checker
```

### On a laptop (with an AWS profile)

```bash
docker run --rm --env-file .env --user "$(id -u):$(id -g)" -v "$PWD/reports:/out" -v "$HOME/.aws:/aws:ro" -e AWS_CONFIG_FILE=/aws/config -e AWS_SHARED_CREDENTIALS_FILE=/aws/credentials -e AWS_PROFILE=default export-s3-checker
```

Replace `default` with your profile name.

### Without a .env

Pass the S3 path as an argument. It replaces `S3_URI`.

```bash
docker run --rm --network host --user "$(id -u):$(id -g)" -v "$PWD/reports:/out" export-s3-checker s3://my-bucket/client-a
```

### Without Docker

```bash
pip install -r requirements.txt
python s3_export_checker.py
```

The report goes to `reports/` and `.env` is read from the current folder.

## Output

Each run writes `reports/s3-export-check-<YYYYMMDD-HHMMSS>.csv` and logs one line per tool:

```
[jira] 03/02/21 to 11/10/25 | 5,210 files | 3.41 GB | 4,982 tickets
```

The exit code is 0 when everything was checked, 1 if a path or a tool failed (the error is in that row's `notes`), and 2 if no S3 path was given.

## Big buckets

The checker first lists every file under the path. It lists folders in parallel (32 requests at a time), so a bucket with folders lists about 5 to 10 times faster than one page of 1,000 files at a time (measured with 50 ms per S3 request; a bucket with no folders at all can't be split). While it lists, it logs its progress every 100,000 files, and at least once a minute:

```
12:02:08 listing s3://datalicensing/
12:03:10   listed 2,400,000 objects so far (38,700 per second, 1m 02s)
```

If those lines stop coming, the listing is stuck (check the network and the AWS credentials).

The whole list is kept in memory, about 350 bytes per file, so 10 million files need about 3.5 GB of RAM. For a bucket that holds many clients, check one client's folder at a time (`s3://datalicensing/<client>/`): it is faster, and the report is per client.

## AWS permissions

The credentials need `s3:ListBucket` on the bucket and `s3:GetObject` on the export folders:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::my-bucket"},
    {"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::my-bucket/*"}
  ]
}
```

## Settings

| Variable | Purpose |
|---|---|
| `S3_URI` | The S3 path that holds the exports (or pass it as an argument) |
| `AWS_REGION` | Optional. Region of the bucket. Access points use the region in their ARN. |
| `S3_ENDPOINT_URL` | Optional. For S3-compatible storage or testing. |
| `OUTPUT_DIR` | Optional. Where to write the report. Default `/out` in Docker, `reports/` otherwise. |

Note: `docker --env-file` does not remove quotes, so write values without quotes.

## Tested end to end

Each exporter was run for real against a mock of its API and delivered into one mock S3 path (`s3://client-exports/acme/`) the way it does in production: FreJun, HubSpot (two runs), Jira and Razorpay pushed with their own S3 code; Slack and migration-downloader were copied with `aws s3 sync` as their READMEs describe. The checker's report was compared with counts taken independently from S3:

| Tool | Start | End | Files | Bytes | Records | Matches |
|---|---|---|---|---|---|---|
| frejun | 01/09/26 | 02/12/26 | 425 | 31,757,231 | 230 calls | yes |
| hubspot (newest run) | 14/03/18 | 19/10/26 | 1,059 | 655,740 | 2,129 CRM records | yes |
| jira | 01/01/17 | 27/11/25 | 509 | 1,450,163 | 242 tickets | yes |
| slack | 06/03/19 | 22/10/25 | 84 | 34,646 | 79 messages | yes |
| razorpay | 03/11/23 | 04/12/26 | 219 | 428,402 | 1,143 records | yes |
| github | 27/05/13 | 20/11/26 | 15 | 88,503 | 4 repos | yes |
| total | | | 3,370 | 35,072,074 | | yes |

The same results came back when the path was the bucket root or a single tool's folder, and when run from the Docker image.
