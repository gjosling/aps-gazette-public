# Proposal: weekly start and monitoring from foiserver

Status: agreed in principle on 2026-12-24. Deferred until the recovery is complete. Nothing is
installed.

## Purpose

GitHub disables a schedule in a public repository after 60 days without activity. That stopped
the dataset on 30 October 2026. foiserver starts the workflow instead. It acquires, processes
and publishes nothing itself.

## One schedule only

1. Remove the `schedule:` block and the `GAZETTE_SCHEDULE` condition from the workflow in the
   same commit that goes with the installation. Set the variable to `off` before that.
2. The script takes `flock -n` on its own lock file, as the other wrappers do.
3. Before it starts a run, it asks GitHub for the runs of this workflow. It starts nothing if one is
   queued or in progress, or if a `weekly` run succeeded in the last 5 days.
4. If two runs start all the same, the workflow allows one at a time, and the lock in R2 stops
   the second writer. The second run finds no new date to request.

## Script

`deploy/start-weekly-run.sh` in this repository, installed in `/home/gabrielle/` with
`install -m 755`. The crontab line goes in `ai-transparency-scraper/deploy/crontab.txt`, which
holds the server's crontab. Proposed time: Friday 17:00 Melbourne time. GitHub started the
earlier runs at 16:00 to 18:00, so the Friday issue was already there. The job sends a few
requests to GitHub and none to an agency, so it shares no host with other jobs.

It sends one request to start `update_dataset.yml` with `mode=weekly`, waits for the end of the
run, and writes one line to `cron.log`. Exit codes follow the other wrappers.

## Credentials

- A fine-grained GitHub token for `aps-gazette-public` only, with permission to read and start
  Actions, and no access to code or secrets. Confirm the exact permission name when it is made.
- An expiry date of at most one year. The monitor warns 30 days before.
- It is in `/home/gabrielle/.gazette-wrapper.env` (mode 600) with `SLACK_WEBHOOK_URL` and
  `HC_UUID`, as for the privacy monitor. The maintainer adds the values. If one is absent, the
  script stops with exit code 78. It never prints them.
- The server needs no R2 and no Anthropic credential.

## Monitoring

A second script, daily, reads only public addresses:

| Condition | Message |
|-----------|---------|
| `corpus_max_gazette_date` older than 10 days, or 24 days from 21 December to 14 January | Release is old |
| SHA-256 in `.meta.json` differs from the dated copy of the same day | Publication incomplete |
| `.meta.json` cannot be read on two days in a row | Public address fails |
| Workflow state is not `active`, or the last run failed | Workflow stopped |

Each run pings Healthchecks. If the server or cron stops, Healthchecks sends the message. A
condition is posted once and then weekly, not daily.

## Until then

After the recovery, the GitHub schedule runs with `GAZETTE_SCHEDULE` set to `on`. GitHub can
disable it again about 60 days after the last push.
