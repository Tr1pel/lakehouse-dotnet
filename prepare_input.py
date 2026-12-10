"""Build the input CSV from the original HW3 download; preserve all source fields as text."""
import csv
import io
import json
import zipfile
from pathlib import Path
from skills import TITLE_TECH, TITLE_ROLE, EXCLUDED

csv.field_size_limit(4_000_000)
source = Path("linkedin-source.zip")
with zipfile.ZipFile(source) as archive:
    with io.TextIOWrapper(archive.open("jobs/job_skills.csv"), encoding="utf-8-sig", newline="") as stream:
        it_ids = {row["job_id"] for row in csv.DictReader(stream) if row["skill_abr"] == "IT"}
    with io.TextIOWrapper(archive.open("postings.csv"), encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        with open("it-vacancies.csv", "w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=reader.fieldnames)
            writer.writeheader()
            total = selected = 0
            for row in reader:
                total += 1
                title = row["title"] or ""
                segment_title = TITLE_TECH.search(title) and TITLE_ROLE.search(title) and not EXCLUDED.search(title)
                if row["job_id"] in it_ids or segment_title:
                    writer.writerow(row)
                    selected += 1
print(json.dumps({"source_rows": total, "it_csv_rows": selected}))
