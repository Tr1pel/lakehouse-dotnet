# ДЗ 6. Iceberg и PySpark

Вариант № 4, разработчик C#/.NET. SQLite, PyIceberg, PySpark local[2] и три таблицы Iceberg. Усложнение — прямое чтение таблиц и их версий через Spark SQL.

В report.pdf приведены результаты. В results находятся проверки качества, топ-10, история снапшотов и сравнение версий. Архив lakehouse-tables.tar.gz содержит SQLite и все три слоя вместе с метаданными, манифестами и Parquet.

## Данные

Тот же архив LinkedIn Job Postings (2023–2024), что в ДЗ 3.

    curl -L --fail https://www.kaggle.com/api/v1/datasets/download/arshkon/linkedin-job-postings -o linkedin-source.zip

SHA-256 архива:

    4890ecccfdbd6b7ec0e57af6012cae2e960ba74c10702f5957be365469acc7a4

prepare_input.py создаёт CSV ИТ-вакансий. Отбираются объявления с категорией Information Technology из jobs/job_skills.csv и заголовки C#/.NET нужного типа для сохранения определения варианта ДЗ 3. Все исходные колонки сохраняются строками. Из 123 849 строк получено 25 286.

Налоговый статус зарплаты отсутствует. salary_net_usd_year — учебный сценарий с удержанием 20% от годовой базовой оплаты в USD. В рубли суммы не переводятся. Зарплаты до удержания независимо сверены с данными ДЗ 3.

## Повторный запуск

Нужны Linux, Java 17 и Python 3.12. Используйте отдельную папку, где ещё нет каталога lake.

    python3 -m venv .venv
    . .venv/bin/activate
    pip install -r requirements.txt
    curl -L --fail https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar -o iceberg.jar
    python prepare_input.py
    python lakehouse.py > run.log 2>&1

Рядом с кодом нужны hw3-input.ndjson и hw3-skills-1.csv, hw3-skills-2.csv, hw3-skills-3.csv. Они включены в репозиторий. Для следующего запуска используйте отдельную копию проекта.

## Готовые таблицы

В Iceberg записаны абсолютные URI Linux. Архив сохраняет исходные пути home/student/lakehouse-dotnet/lake. В отдельной Linux-среде восстановите его с корнем /.

    sudo tar -xzf lakehouse-tables.tar.gz -C /
    python inspect_tables.py

Для произвольного пути создайте таблицы повторным запуском lakehouse.py.

## Сверка

Частоты всех наборов, топ-10 и точные медианы до удержания сверены с ДЗ 3. Медианы до удержания проверяет независимый Python-код по сохранённому входу ДЗ 3.

Тег hw3 использует порог 30 зарплат, вторая версия — 10. У ДЗ 3 такого порога для всей витрины не было, поэтому доступность медиан отличается. Учебное удержание уменьшает суммы на 20%.
