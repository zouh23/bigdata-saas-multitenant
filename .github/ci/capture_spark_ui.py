"""Capturer les véritables interfaces Spark et les DAG des jobs batch."""
import json
import argparse
import time
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright


def fetch(url):
    for _ in range(30):
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                value = json.load(response)
                if value:
                    return value
        except OSError:
            pass
        time.sleep(2)
    raise RuntimeError(f"Spark History API unavailable: {url}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", default="preuves-docker")
    parser.add_argument("--browser", help="Chemin d'un navigateur Chromium local")
    parser.add_argument("--replay", action="store_true", help="Capturer uniquement le DAG des journaux rejoués")
    args = parser.parse_args()
    root = Path(args.directory)
    root.mkdir(parents=True, exist_ok=True)
    applications = fetch("http://localhost:18080/api/v1/applications")
    (root / "spark-applications.json").write_text(json.dumps(applications, indent=2))
    with sync_playwright() as p:
        launch_options = {"executable_path": args.browser} if args.browser else {"channel": "chrome"}
        browser = p.chromium.launch(**launch_options, headless=True, args=["--no-sandbox"])
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        if not args.replay:
            page.goto("http://localhost:8080/", wait_until="networkidle")
            page.screenshot(path=root / "spark-master-docker.png", full_page=True)
        for app in applications:
            app_id = app["id"]
            label = "rdd" if "RDD" in app["name"] else "dataframe"
            prefix = f"http://localhost:18080/api/v1/applications/{app_id}"
            jobs = fetch(prefix + "/jobs")
            (root / f"spark-jobs-{label}.json").write_text(json.dumps(jobs, indent=2))
            job = max(jobs, key=lambda item: len(item.get("stageIds", [])))
            page.goto(f"http://localhost:18080/history/{app_id}/jobs/job/?id={job['jobId']}", wait_until="networkidle")
            dag = page.locator("#dag-viz-graph")
            if dag.count() and dag.evaluate("e => e.getBoundingClientRect().height") == 0:
                page.locator("#job-dag-viz .expand-dag-viz-arrow").click()
            page.mouse.move(1200, 70)
            page.locator("#dag-viz-graph svg").wait_for(timeout=10000)
            suffix = "-replay" if args.replay else ""
            page.screenshot(path=root / f"spark-dag-{label}{suffix}.png", full_page=True)
        browser.close()


if __name__ == "__main__":
    main()
