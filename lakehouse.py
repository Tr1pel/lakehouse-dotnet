import csv
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
from pyiceberg.catalog import load_catalog
from pyspark.sql import SparkSession, functions as F
from skills import SKILLS, STATE_CODES, TECH, ROLE, NOT_ROLE

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "lake"
RESULTS = ROOT / "results"
RESULTS.mkdir(exist_ok=True)
DATA.mkdir(exist_ok=True)
catalog = load_catalog("local", type="sql", uri=f"sqlite:///{DATA}/catalog.db",
                       warehouse=f"file://{DATA}/warehouse")
catalog.create_namespace_if_not_exists("vacancies")
spark = (SparkSession.builder.master("local[2]").appName("CSharpIcebergHW6")
         .config("spark.jars", str(ROOT / "iceberg.jar"))
         .config("spark.driver.memory", "1g")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print(f"VERSIONS spark={spark.version} pyiceberg=0.10.0")

def save(name, value):
    (RESULTS / name).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")

def write_table(name, arrow, partition_month=False):
    if catalog.table_exists(f"vacancies.{name}"):
        table = catalog.load_table(f"vacancies.{name}")
        if table.scan().count() != len(arrow):
            raise RuntimeError(f"Existing {name} has a different row count. Use a new project directory.")
        print(f"ICEBERG {name} existing_rows={len(arrow)} snapshot={table.current_snapshot().snapshot_id}")
        return table
    table = catalog.create_table(f"vacancies.{name}", schema=arrow.schema)
    if partition_month:
        table.update_spec().add_field("published", "month", "published_month").commit()
    table.append(arrow)
    print(f"ICEBERG {name} rows={len(arrow)} snapshot={table.current_snapshot().snapshot_id}")
    return table

def direct(table):
    # Spark reads Iceberg metadata and plans its Parquet files directly.
    return spark.read.format("iceberg").load(table.metadata_location)

def arrow_rows(frame, schema):
    return pa.Table.from_pylist([r.asDict(recursive=True) for r in frame.collect()], schema=schema)

with open(ROOT / "it-vacancies.csv", encoding="utf-8", newline="") as file:
    names = next(csv.reader(file))
bronze_arrow = pacsv.read_csv(ROOT / "it-vacancies.csv",
    parse_options=pacsv.ParseOptions(newlines_in_values=True),
    convert_options=pacsv.ConvertOptions(column_types={n: pa.string() for n in names},
                                        strings_can_be_null=False))
bronze = write_table("bronze", bronze_arrow)
assert all(pa.types.is_string(field.type) for field in bronze_arrow.schema)
raw = direct(bronze)
raw.createOrReplaceTempView("bronze")
print("SPARK SQL bronze rows=", spark.sql("SELECT count(*) FROM bronze").first()[0])
# Match HW3 segment and geography; no dependence on pre-filtered JSON.
segment = raw.filter(F.lower("title").rlike(TECH) & F.lower("title").rlike(ROLE)
    & ~F.lower("title").rlike(NOT_ROLE))
state = F.trim(F.element_at(F.split("location", ","), -1))
segment = segment.filter(state.isin(STATE_CODES) | (F.col("location") == "United States"))
body = F.concat_ws("\n", "title", "description", "skills_desc")
skill_exprs = [F.when(F.lower(body).rlike(r"(?<![a-z0-9_.#])(?:" + pattern +
                     r")(?![a-z0-9_])"), F.lit(name.lower())) for name, pattern in SKILLS.items()]
skills = F.array_sort(F.array_distinct(F.filter(F.array(*skill_exprs), lambda x: x.isNotNull())))
low = F.when(F.col("min_salary").cast("double") > 0, F.col("min_salary").cast("double"))
high = F.when(F.col("max_salary").cast("double") > 0, F.col("max_salary").cast("double"))
mid = F.when(low.isNotNull() & high.isNotNull(), (low + high) / 2).otherwise(
    F.coalesce(low, high, F.col("med_salary").cast("double")))
factor = F.create_map(*[F.lit(x) for pair in [
    ("YEARLY",1),("HOURLY",2080),("MONTHLY",12),("WEEKLY",52),("BIWEEKLY",26)] for x in pair])
gross = mid * F.element_at(factor, F.col("pay_period"))
gross = F.when((F.col("currency") == "USD") & (F.col("compensation_type") == "BASE_SALARY")
               & gross.between(20000,1000000), F.round(gross,2))
clean = segment.select(F.col("job_id").cast("long").alias("id"), "title",
    F.when(state.isin(STATE_CODES),state).otherwise(F.lit("")).alias("region"),
    F.to_date(F.timestamp_millis(F.col("original_listed_time").cast("long"))).alias("published"),
    skills.alias("skills"), gross.alias("salary_gross_usd_year"),
    F.round(gross * F.lit(0.8),2).alias("salary_net_usd_year"))
clean = clean.cache()
checks = {}
# Missing id/title cannot identify a vacancy and would corrupt grouping and joins.
checks["mandatory_fields"] = clean.filter(F.col("id").isNull() | (F.trim("title") == "")).count()
# Duplicate ids would count the same vacancy more than once.
checks["duplicate_ids"] = clean.count() - clean.select("id").distinct().count()
# Invalid or future publication dates break monthly partitions and period comparisons.
checks["invalid_date"] = clean.filter(F.col("published").isNull() | (F.col("published") > F.current_date())).count()
# Skills must be a nonempty sorted set so one vacancy contributes once to a stack.
checks["skills_set"] = clean.filter((F.size("skills") == 0) |
    (F.size("skills") != F.size(F.array_distinct("skills"))) |
    F.exists("skills", lambda x: x.isNull() | (F.trim(x) == ""))).count()
# Net pay must be positive and below gross; catches conversion sign and multiplier errors.
checks["net_bounds"] = clean.filter(F.col("salary_net_usd_year").isNotNull() &
    ((F.col("salary_net_usd_year") <= 0) |
     (F.col("salary_net_usd_year") > F.col("salary_gross_usd_year")))).count()
# Values outside the HW3 annual USD range or unsupported pay units become NULL, never zero.
checks["salary_consistency"] = clean.filter(F.col("salary_gross_usd_year").isNotNull() &
    ~F.col("salary_gross_usd_year").between(20000,1000000)).count()
save("quality.json", checks)
assert all(v == 0 for v in checks.values()), checks
print("QUALITY", json.dumps(checks))
clean = clean.dropDuplicates(["id"])
silver_schema = pa.schema([("id",pa.int64()),("title",pa.string()),("region",pa.string()),
    ("published",pa.date32()),("skills",pa.list_(pa.string())),("salary_gross_usd_year",pa.float64()),
    ("salary_net_usd_year",pa.float64())])
silver = write_table("silver",arrow_rows(clean,silver_schema),
    partition_month=True)
s = direct(silver).cache()
s.createOrReplaceTempView("silver")
print("SPARK SQL silver", spark.sql("SELECT count(*) jobs,count(salary_net_usd_year) paid FROM silver").first())
save("partitions.json", silver.inspect.partitions().to_pylist())
# Exact percentile gives the same even-sample interpolation as Python statistics.median.
s.createOrReplaceTempView("silver")
stacks = spark.sql("""
WITH singles AS (
 SELECT id, salary_gross_usd_year, salary_net_usd_year, pos, skill
 FROM silver LATERAL VIEW posexplode(skills) e AS pos,skill
),
stacks AS (
 SELECT id, array(skill) stack,salary_gross_usd_year,salary_net_usd_year FROM singles
 UNION ALL
 SELECT a.id,array(a.skill,b.skill),a.salary_gross_usd_year,a.salary_net_usd_year
 FROM singles a JOIN singles b ON a.id=b.id AND a.pos<b.pos
 UNION ALL
 SELECT a.id,array(a.skill,b.skill,c.skill),a.salary_gross_usd_year,a.salary_net_usd_year
 FROM singles a JOIN singles b ON a.id=b.id AND a.pos<b.pos
 JOIN singles c ON b.id=c.id AND b.pos<c.pos
)
SELECT size(stack) stack_size, stack, count(*) vacancies,
 count(salary_net_usd_year) salary_count,
 percentile(salary_gross_usd_year,0.5) gross_median,
 percentile(salary_net_usd_year,0.5) net_median
FROM stacks GROUP BY stack
""").cache()
stats = stacks.collect()
counts = {(r.stack_size,tuple(r.stack)):r for r in stats}
for k in (1,2,3):
    with open(ROOT/f"hw3-skills-{k}.csv",encoding="utf-8",newline="") as file:
        baseline = list(csv.DictReader(file))
    actual = sorted([r for r in stats if r.stack_size == k], key=lambda r:(-r.vacancies,tuple(r.stack)))
    expected = [(tuple(row[f"skill_{i}"] for i in range(1,k+1)),int(row["vacancies"])) for row in baseline]
    assert [(tuple(r.stack),r.vacancies) for r in actual] == expected
    save(f"top10-{k}.json",[r.asDict() for r in actual[:10]])
    print(f"MATCH HW3 k={k} all_rows={len(actual)} top10=10/10")
# Independent HW3 Python baseline salary values, computed on the saved HW3 input.
from statistics import median
from itertools import combinations
old_jobs = [json.loads(line) for line in (ROOT/"hw3-input.ndjson").read_text().splitlines()]
baseline_pay = {}
for job in old_jobs:
    for k in (1,2,3):
        for stack in combinations(sorted(set(x.lower().strip() for x in job["skills"])),k):
            if job["salary"] is not None:
                baseline_pay.setdefault((k,stack),[]).append(job["salary"])
for key,pay in baseline_pay.items():
    assert abs(counts[key].gross_median - median(pay)) < 0.00001
print(f"MATCH HW3 gross medians all_salaried_stacks={len(baseline_pay)}")
gold_schema=pa.schema([("stack_size",pa.int32()),("stack",pa.list_(pa.string())),
    ("vacancies",pa.int64()),("salary_count",pa.int64()),("salary_median",pa.float64())])
def gold_arrow(threshold):
    data=[{"stack_size":r.stack_size,"stack":r.stack,"vacancies":r.vacancies,
           "salary_count":r.salary_count,"salary_median":r.net_median if r.salary_count>=threshold else None}
          for r in stats]
    return pa.Table.from_pylist(data,schema=gold_schema)
if catalog.table_exists("vacancies.gold"):
    gold = catalog.load_table("vacancies.gold")
    assert "hw3" in gold.refs() and len(gold.metadata.snapshots) >= 2
else:
    gold = write_table("gold",gold_arrow(30))
    old_snapshot = gold.current_snapshot().snapshot_id
    gold.manage_snapshots().create_tag(old_snapshot,"hw3").commit()
    gold.overwrite(gold_arrow(10))
tag_id = gold.refs()["hw3"].snapshot_id
old_version = gold.scan(snapshot_id=tag_id).to_arrow()
new_version = gold.scan().to_arrow()
old_values={tuple(r["stack"]):r["salary_median"] for r in old_version.to_pylist()}
new_values={tuple(r["stack"]):r["salary_median"] for r in new_version.to_pylist()}
changed=[key for key,v in new_values.items() if old_values[key] is None and v is not None]
summary={"bronze_rows":len(bronze_arrow),"silver_rows":clean.count(),"paid":s.filter(
    F.col("salary_net_usd_year").isNotNull()).count(),"gold_rows":len(stats),
    "hw3_tag_snapshot":tag_id,"current_snapshot":gold.current_snapshot().snapshot_id,
    "median30_nonnull":sum(v is not None for v in old_values.values()),
    "median10_nonnull":sum(v is not None for v in new_values.values()),
    "newly_visible_medians":len(changed),"gross_median_checks":len(baseline_pay),
    "months":[r.asDict() for r in s.groupBy(F.date_format("published","yyyy-MM").alias("month")).count().collect()]}
save("summary.json",summary)
save("snapshots.json",gold.inspect.snapshots().to_pylist())
save("refs.json",gold.inspect.refs().to_pylist())
save("changed-examples.json",[{**counts[(len(k),k)].asDict(),"old_median":None,"new_median":new_values[k]}
                             for k in sorted(changed)[:10]])
print("SNAPSHOTS",gold.inspect.snapshots().to_pylist())
print("REFS",gold.inspect.refs().to_pylist())
# Bonus direct Spark SQL reads both real Iceberg snapshots, without a Parquet path shortcut.
current=direct(gold)
current.createOrReplaceTempView("gold_current")
old_sql=spark.read.format("iceberg").option("snapshot-id",str(tag_id)).load(gold.metadata_location)
old_sql.createOrReplaceTempView("gold_hw3")
for view in ("gold_hw3","gold_current"):
    row=spark.sql(f"SELECT count(*) rows,count(salary_median) visible FROM {view}").first()
    print("SPARK SQL",view,row)
    assert row.rows == len(stats)
    assert row.visible == (summary["median30_nonnull"] if view=="gold_hw3" else summary["median10_nonnull"])
save("tables.json",{name:catalog.load_table(f"vacancies.{name}").metadata_location
                    for name in ("bronze","silver","gold")})
print("SUMMARY",json.dumps(summary,default=str))
spark.stop()
