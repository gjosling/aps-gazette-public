#!/usr/bin/env python3
"""
notify.py — Say which part of a production run failed and what that means.

The last step of .github/workflows/update_dataset.yml, on failure or cancellation only.
Reads the outcome of each step from STEPS_JSON (toJSON(steps)). Writes a GitHub error
annotation and the job summary, and posts to Slack if the secret SLACK_WEBHOOK_URL exists.
GitHub also sends its own failure email. Holds no value from a notice.
"""

import json
import os
import sys
from pathlib import Path

import requests

# step id in the workflow: (part of the run, what it means)
RESUMES = "The next run continues from the saved state."
PARTS = {
    "setup":     ("Setup", "Nothing was read or written."),
    "lock":      ("Setup", "Another run holds the production lock, or R2 did not answer. Nothing was written."),
    "pull":      ("Setup", "The state could not be read from R2. Nothing was written."),
    "reconcile": ("Acquisition", "The manifest and the R2 archive could not be reconciled. No gazette was requested."),
    "download":  ("Acquisition", "No date could be resolved at the source. The dates are tried again on the next run."),
    "archive":   ("Acquisition", "New PDFs may not be in R2. The next run fetches only those that are missing."),
    "save_acquisition": ("Acquisition", "The PDFs are in R2, the manifest is not saved. The next run reconciles them."),
    "parse":     ("Processing", "PDFs are archived. " + RESUMES),
    "check_raw": ("Processing", "Parsed rows and parse log do not agree, so they were not saved. " + RESUMES),
    "save_state": ("Processing", "The state was not saved, because it would lose data or another writer changed it."),
    "build":     ("Candidate generation", "A build step or its validation failed. " + RESUMES),
    "classify":  ("Candidate generation", "Paid results and batch ids received so far are saved. " + RESUMES),
    "fetch":     ("Publication", "The candidate could not be read. Nothing was published."),
    "previous":  ("Candidate generation", "The public release could not be read for the comparison."),
    "check":     ("Candidate generation", "The release was withheld by 10_check_release.py."),
    "store":     ("Candidate generation", "The candidate was not stored in private R2."),
    "publish":   ("Publication", "Publication stopped. Compare the public .meta.json with the parquet, then run again."),
}


def describe(steps: dict, report: dict | None) -> tuple:
    """Return (title, text) for the first step that failed."""
    bad = [i for i in PARTS if steps.get(i, {}).get("outcome") in ("failure", "cancelled")]
    if not bad:
        return "Gazette run stopped", ("The run was cancelled or timed out between steps. " + RESUMES)
    step = bad[0]
    part, meaning = PARTS[step]
    verb = "cancelled or timed out" if steps[step]["outcome"] == "cancelled" else "failed"
    title = f"Gazette run: {part.lower()} {verb} at step '{step}'"
    lines = [meaning]
    if step == "check" and report:
        title = "Gazette release withheld"
        lines += [f"- {f['label']}: {f['detail']}" for f in report["findings"] if f["severity"] == "FAIL"]
    if step != "publish":
        lines.append("The last public release is unchanged.")
    if len(bad) > 1:
        lines.append(f"Also failed: {', '.join(bad[1:])}.")
    return title, "\n".join(lines)


def main() -> int:
    path = Path("data/release_check.json")
    title, text = describe(json.loads(os.environ.get("STEPS_JSON") or "{}"),
                           json.loads(path.read_text()) if path.exists() else None)
    url = "{GITHUB_SERVER_URL}/{GITHUB_REPOSITORY}/actions/runs/{GITHUB_RUN_ID}".format_map(
        {k: os.environ.get(k, "") for k in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID")})
    print(f"::error title={title}::{text.replace(chr(10), '%0A')}")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(f"## {title}\n\n{text}\n")
    hook = os.environ.get("SLACK_WEBHOOK_URL")
    if hook:
        try:
            requests.post(hook, json={"text": f"{title}\n{text}\n{url}"}, timeout=20).raise_for_status()
        except requests.RequestException as e:
            print(f"::warning::Slack message not sent: {type(e).__name__}")   # never print the address
    else:
        print("SLACK_WEBHOOK_URL is not set. GitHub's own failure email is the only message.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
