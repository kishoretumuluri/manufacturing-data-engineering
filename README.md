# Manufacturing Data Engineering Project

## Overview

This project demonstrates an end-to-end **PySpark data engineering pipeline** built to process manufacturing and maintenance data.
It covers analytical querying, ETL pipeline design, data quality handling, and unit testing using production-style practices.

---

## Project Structure

```
manufacturing-data-engineering/
├── data/
│   ├── manufacturing_factory_dataset.csv
│   └── maintenance_events.csv
├── task2_sql_analysis/
│   └── task2_sql_analysis.py
├── task3_pyspark_pipeline/
│   └── pipeline.py
├── output/
│   ├── csv/
│   └── parquet/
├── tests/
│   └── test_transformations.py
├── requirements.txt
├── commands.txt
└── README.md
```

---

## Tech Stack

* Python 3.11
* PySpark
* Docker (for Spark execution on Windows)
* pytest
* CSV & Parquet

---

## Getting Started

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

---

## Task 2 – Spark SQL Analysis

Analyzes maintenance data to generate key metrics:

* Total cost and downtime
* Event counts
* Unplanned breakdowns
* Average downtime

```bash
python task2_sql_analysis/task2_sql_analysis.py
```

---

## Task 3 – PySpark ETL Pipeline

Builds a fact dataset by:

* Cleaning manufacturing and maintenance data
* Handling missing values
* Joining on `(factory_id, line_id)`
* Writing results to CSV and Parquet

### Run using Docker

```bash
docker build -t manufacturing-spark .
docker run --rm -v "%cd%:/app" manufacturing-spark
```

Outputs are written to:

```
output/csv/
output/parquet/
```

> Docker is used to avoid Spark/Hadoop issues on Windows and ensure consistent execution.

---

## Task 4 – Unit Testing

Tests focus on transformation correctness:

* Null value handling
* Join and schema validation

```bash
pytest tests/
```

---

## Assumptions

* Missing numeric values default to zero
* Maintenance records may be missing
* Batch processing only
* Data is analytics-focused, not transactional

---

## Summary

This project showcases:

* Practical PySpark ETL development
* Clean data modeling
* Reliable transformation testing
