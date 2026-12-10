from pyiceberg.catalog import load_catalog
from pathlib import Path

root = Path("/home/student/lakehouse-dotnet/lake")
catalog = load_catalog("local", type="sql", uri=f"sqlite:///{root}/catalog.db",
                       warehouse=f"file://{root}/warehouse")
for name in ("bronze", "silver", "gold"):
    table = catalog.load_table(f"vacancies.{name}")
    print(name, "rows=", table.scan().count(), "partition_spec=", table.spec())
gold = catalog.load_table("vacancies.gold")
print(gold.inspect.snapshots())
print(gold.inspect.refs())
for label, snap in (("hw3",gold.refs()["hw3"].snapshot_id),
                    ("current",gold.current_snapshot().snapshot_id)):
    arrow = gold.scan(snapshot_id=snap).to_arrow()
    print(label, "rows=",len(arrow),"medians=",len(arrow)-arrow["salary_median"].null_count)
