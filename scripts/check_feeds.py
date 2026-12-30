#!/usr/bin/env python3
"""Check every feed in feeds.json and report which ones work. Run it by hand or with the 'Check feeds' workflow."""
import json, os, sys
from datetime import datetime, timezone
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fetch_news as fn

def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "feeds.json"
    feeds = json.load(open(path, encoding="utf-8"))
    rows, bad = [], 0
    for feed in feeds:
        _, items = fn.fetch(feed)
        dates = [i["date"] for i in items if i["date"]]
        newest = max(dates) if dates else None
        age = (datetime.now(timezone.utc) - newest).days if newest else None
        if not items: verdict = "FAILED (no items)"
        elif age is not None and age > 14: verdict = f"STALE (newest {age} days old)"
        else: verdict = "ok"
        bad += verdict != "ok"
        rows.append((feed["name"], feed.get("country") or "-", verdict, len(items), newest.strftime("%Y-%m-%d") if newest else "-", feed["url"]))
    lines = ["| Feed | Country | Result | Items | Newest | Address |", "|---|---|---|---|---|---|"]
    lines += [f"| {n} | {c} | {v} | {k} | {d} | {u} |" for n, c, v, k, d, u in rows]
    lines += ["", f"{len(rows) - bad} of {len(rows)} feeds are working. Fix or remove the others in feeds.json."]
    out = "\n".join(lines)
    print(out)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8").write(out + "\n")

if __name__ == "__main__":
    main()
