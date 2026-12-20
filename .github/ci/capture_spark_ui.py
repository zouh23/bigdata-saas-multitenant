"""Capturer les véritables interfaces Spark et les DAG des jobs batch."""
import json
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
    root = Path("preuves-docker")
    applications = fetch("http://localhost:18080/api/v1/applications")
    (root / "spark-applications.json").write_text(json.dumps(applications, indent=2))
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", headless=True, args=["--no-sandbox"])
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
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
            dag = page.get_by_text("DAG Visualization", exact=False).first
            if dag.count():
                dag.click()
                page.wait_for_timeout(700)
            page.screenshot(path=root / f"spark-dag-{label}.png", full_page=True)
        browser.close()


if __name__ == "__main__":
    main()
