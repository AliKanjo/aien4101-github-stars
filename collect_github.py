"""
AIEN4101 term project - Data collection
Popular GitHub repositories: which properties are associated with the number of stars?

Sample design (stratified):
  - public, non-fork repositories created between 2022-01-01 and 2024-12-31
  - at least 10 stars
  - for every creation month (36) and every star range (9) one search request,
    up to 100 repositories each (GitHub returns at most 100 per page)
  - for every request we also store GitHub's total_count = how many repositories
    exist in that month and star range (the population size of the stratum)

Outputs (folder data/):
  raw/search_YYYY-MM_<stars>.json.gz   every API answer exactly as received (raw data)
  collection_log.csv                   one line per request: query, status, total_count, returned
  repos_raw.csv                        all returned repositories, flattened to one row each
                                       (no cleaning: duplicates and missing values kept)

Run:  python collect_github.py      (about 15 minutes; restartable: finished requests are skipped)
Optional: set environment variable GITHUB_TOKEN for your own token.
"""

import gzip
import json
import os
import time
from datetime import datetime, timezone

import pandas as pd
import requests

OUT = "data"
RAW = os.path.join(OUT, "raw")
os.makedirs(RAW, exist_ok=True)

MONTHS = pd.period_range("2022-01", "2024-12", freq="M")
STAR_RANGES = [(10, 14), (15, 24), (25, 49), (50, 99), (100, 199),
               (200, 499), (500, 999), (1000, 4999), (5000, None)]

URL = "https://api.github.com/search/repositories"
HEADERS = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
if os.environ.get("GITHUB_TOKEN"):
    HEADERS["Authorization"] = "Bearer " + os.environ["GITHUB_TOKEN"]


def log(msg):
    print(datetime.now().strftime("%H:%M:%S"), msg, flush=True)


def star_text(lo, hi):
    return f"{lo}..{hi}" if hi else f">={lo}"


def search(query):
    """One search request with waiting on rate limits. Returns (status, json, headers)."""
    for attempt in range(1, 8):
        r = requests.get(URL, params={"q": query, "sort": "stars", "order": "desc",
                                      "per_page": 100, "page": 1},
                         headers=HEADERS, timeout=60)
        if r.status_code == 200:
            remaining = int(r.headers.get("X-RateLimit-Remaining", 1))
            if remaining == 0:
                wait = max(int(r.headers.get("X-RateLimit-Reset", time.time() + 60)) - time.time(), 0) + 2
                log(f"   rate limit reached, waiting {wait:.0f} s")
                time.sleep(wait)
            return r.status_code, r.json(), r.headers
        if r.status_code in (403, 429):
            reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
            wait = max(reset - time.time(), 5) + 2
            log(f"   {r.status_code} rate limited, waiting {wait:.0f} s")
            time.sleep(wait)
            continue
        log(f"   HTTP {r.status_code} (try {attempt}): {r.text[:200]}")
        time.sleep(10 * attempt)
    return r.status_code, None, r.headers


def flatten(item, month, lo, hi, collected_at):
    lic = item.get("license") or {}
    owner = item.get("owner") or {}
    return {
        "id": item["id"],
        "full_name": item["full_name"],
        "owner_type": owner.get("type"),
        "stars": item["stargazers_count"],
        "forks": item["forks_count"],
        "watchers": item["watchers_count"],
        "open_issues": item["open_issues_count"],
        "size_kb": item["size"],
        "language": item["language"],
        "license": lic.get("spdx_id"),
        "topics": ";".join(item.get("topics") or []),
        "description": item["description"],
        "homepage": item["homepage"],
        "has_issues": item["has_issues"],
        "has_projects": item["has_projects"],
        "has_wiki": item["has_wiki"],
        "has_pages": item["has_pages"],
        "has_discussions": item.get("has_discussions"),
        "archived": item["archived"],
        "is_template": item.get("is_template"),
        "default_branch": item["default_branch"],
        "created_at": item["created_at"],
        "updated_at": item["updated_at"],
        "pushed_at": item["pushed_at"],
        "sample_month": str(month),
        "sample_star_range": star_text(lo, hi),
        "collected_at": collected_at,
    }


def main():
    log_rows, repo_rows = [], []
    n_total = len(MONTHS) * len(STAR_RANGES)
    done = 0
    for month in MONTHS:
        start = month.start_time.strftime("%Y-%m-%d")
        end = month.end_time.strftime("%Y-%m-%d")
        for lo, hi in STAR_RANGES:
            done += 1
            stars = star_text(lo, hi)
            query = f"created:{start}..{end} stars:{stars} fork:false is:public"
            fname = os.path.join(RAW, f"search_{month}_{stars.replace('>=', 'ge').replace('..', '-')}.json.gz")

            if os.path.exists(fname):
                with gzip.open(fname, "rt", encoding="utf-8") as f:
                    saved = json.load(f)
                data, status, collected_at = saved["response"], saved["status"], saved["collected_at"]
            else:
                status, data, _ = search(query)
                collected_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
                with gzip.open(fname, "wt", encoding="utf-8") as f:
                    json.dump({"query": query, "status": status, "collected_at": collected_at,
                               "response": data}, f)
                time.sleep(2.1)   # stay under 30 searches per minute

            items = (data or {}).get("items", [])
            log_rows.append({"month": str(month), "star_range": stars, "query": query,
                             "status": status, "total_count": (data or {}).get("total_count"),
                             "incomplete_results": (data or {}).get("incomplete_results"),
                             "returned": len(items), "collected_at": collected_at})
            for it in items:
                repo_rows.append(flatten(it, month, lo, hi, collected_at))
            if done % 9 == 0:
                log(f"{done}/{n_total} requests done, {len(repo_rows):,} repositories so far")

    pd.DataFrame(log_rows).to_csv(os.path.join(OUT, "collection_log.csv"), index=False)
    pd.DataFrame(repo_rows).to_csv(os.path.join(OUT, "repos_raw.csv"), index=False, encoding="utf-8")
    log(f"ALL DONE: {len(repo_rows):,} rows in repos_raw.csv")


if __name__ == "__main__":
    main()
