# export-s3-checker

Checks the exports our data exporters put in S3 and writes a CSV report with one row per tool:

| Column | Meaning |
|---|---|
| `start_date` | Date of the oldest record, as dd/mm/yy (oldest call, ticket, message, repo...) |
| `end_date` | Date of the newest record, as dd/mm/yy |
| `files` | Number of S3 objects in the tool's export |
| `total_size` / `total_bytes` | Total size of those objects |
| `records` / `record_unit` | Number of records in the tool's own unit (calls, tickets, messages...) |
| `dates_from` | Which field the dates come from |
| `notes` | Extra details: runs not counted, sites or accounts found, errors |

It only reads from S3. It never changes or deletes anything.

## Supported tools

| Tool | Exporter | Unit | Start and end dates come from |
|---|---|---|---|
| `frejun` | [lh2-ai/FreJun-data-exporter](https://github.com/lh2-ai/FreJun-data-exporter) | calls | `call_start_time` of every call in `frejun/raw/calls/*/page-*.json` |
| `hubspot` | [lh2-ai/hubspot-export](https://github.com/lh2-ai/hubspot-export) | CRM records | `createdAt` of every record in `crm/objects/*/records/part-*.jsonl.gz` |
| `jira` | [lh2-ai/jira-exporter](https://github.com/lh2-ai/jira-exporter) | tickets | `created` column of `<site>/issues.csv` (falls back to the ticket files) |
| `slack` | [lh2-ai/slack-exporter](https://github.com/lh2-ai/slack-exporter) | messages | Day file names `<channel>/YYYY-MM-DD.json` |
| `razorpay` | [lh2-ai/razorpay-exporter](https://github.com/lh2-ai/razorpay-exporter) | records | `created_at` in each entity's oldest and newest `YYYY-MM.jsonl`, and in `all.jsonl` |
| `github` | [data847/migration-downloader](https://github.com/data847/migration-downloader) | repos | Repo `created_at` (start) and last `pushed_at` (end), from `extras/<repo>/repo-metadata.json`, or from inside the archive if that file is missing |

Timestamps that carry a time zone are converted to UTC before taking the date. FreJun's call times have no time zone and are used as FreJun gives them (IST).

### Things to know per tool

- **HubSpot**: each run (`hubspot/<RUN_ID>/`) is a full snapshot. Only the newest run is counted, so files are not counted twice. Older runs are listed in `notes` with their file count and size.
- **Jira**: one location can hold several Jira sites (one `<host>/` folder each). They are added together and listed in `notes`.
- **Slack**: the message count comes from the export's `summary.json`. If that file is missing, the checker counts the messages in every day file, which takes longer.
- **Razorpay**: one location can hold several key IDs (`rzp_live_...`, `rzp_test_...`). They are added together and listed in `notes`. `settlement_recon` is left out of the dates because its months are request months, not record dates.
- **GitHub**: a repo is counted once even if it appears in several runs. When a repo has no `repo-metadata.json` (the exporter's extras were off), the checker streams its archive until it finds the repo details. For big repos this downloads part of the archive.
- **Files and size** include everything under the tool's folder: data, logs, state files and CSV copies.

## Setup

1. Copy the example settings and fill in the locations you want to check:

   ```bash
   cp .env.example .env
   ```

   Use the same S3 location the exporter was given. The checker finds the tool's own folder inside it (`frejun/`, `hubspot/`, `migration-downloader/`). Leave a line empty to skip that tool.

   ```dotenv
   FREJUN_S3_URI=s3://my-bucket/client-a
   HUBSPOT_S3_URI=s3://my-bucket/client-a
   JIRA_S3_URI=s3://my-bucket/client-a/jira-exports
   SLACK_S3_URI=s3://my-bucket/client-a/slack
   RAZORPAY_S3_URI=s3://my-bucket/client-a/razorpay-exports
   GITHUB_S3_URI=s3://my-bucket/client-a/github
   ```

   S3 access points work too: `s3://arn:aws:s3:<region>:<account>:accesspoint/<name>/<folder>`.
   To check two locations for the same tool, separate them with a comma. Each gets its own row.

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

### Checking one location without a .env

Pass `tool=s3://...` arguments. They replace the `.env` locations.

```bash
docker run --rm --network host --user "$(id -u):$(id -g)" -v "$PWD/reports:/out" export-s3-checker jira=s3://my-bucket/client-a/jira-exports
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

The exit code is 0 when every location was checked, 1 if any location failed (the error is in that row's `notes`), and 2 if no locations were given.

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
| `<TOOL>_S3_URI` | Location of each tool's export (`FREJUN`, `HUBSPOT`, `JIRA`, `SLACK`, `RAZORPAY`, `GITHUB`) |
| `AWS_REGION` | Optional. Region of the bucket. Access points use the region in their ARN. |
| `S3_ENDPOINT_URL` | Optional. For S3-compatible storage or testing. |
| `OUTPUT_DIR` | Optional. Where to write the report. Default `/out` in Docker, `reports/` otherwise. |

Note: `docker --env-file` does not remove quotes, so write values without quotes.
