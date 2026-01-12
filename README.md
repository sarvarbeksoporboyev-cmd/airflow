# Airflow ➜ Pandas ➜ MongoDB (Dataset-triggered) pipeline

This repo contains:

- **DAG 1** (`reviews_transform_dag`) that:
  1) waits for a raw CSV file to appear in a folder (FileSensor),
  2) branches (`task.branch`) depending on whether the file is empty,
  3) if non-empty, runs a **TaskGroup** of Pandas transformations, and
  4) emits an Airflow **Dataset** (data-aware scheduling) for the final processed file.

- **DAG 2** (`reviews_load_to_mongo_dag`) that is **triggered by the Dataset** and loads the processed file into MongoDB.

The project uses Docker Compose to run:

- Apache Airflow (webserver + scheduler + Postgres metadata DB)
- MongoDB

---

## 1) Prerequisites

- Docker + Docker Compose

---

## 2) Project structure

```
.
├── dags/
│   ├── reviews_transform_dag.py
│   ├── reviews_load_to_mongo_dag.py
│   └── shared/
│       ├── constants.py
│       └── utils.py
├── data/
│   ├── input/
│   └── output/
├── scripts/
│   └── log_empty_file.sh
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
└── README.md
```

---

## 3) Configuration

1) Copy the example env file:

```bash
cp .env.example .env
```

2) **Put the raw CSV into** `data/input/` with this exact name:

- `data/input/tiktok_google_play_reviews.csv`

> The DAG's FileSensor is configured to watch this filename.

---

## 4) Run Airflow + MongoDB locally

From the repository root:

```bash
docker compose up airflow-init
docker compose up -d
```

### Airflow UI

- URL: http://localhost:8080
- Username: `airflow`
- Password: `airflow`

### MongoDB

- Host: `localhost`
- Port: `27017`

In MongoDB Compass, connect with:

- `mongodb://localhost:27017`

The loader DAG writes to:

- database: `airflow_reviews`
- collection: `reviews`

---

## 5) DAG behavior

### DAG 1: `reviews_transform_dag`

1) **FileSensor** waits for `data/input/tiktok_google_play_reviews.csv`
2) `task.branch` checks if the file is empty
   - if empty: runs a **Bash** script (`scripts/log_empty_file.sh`) that prints a message
   - if not empty: runs the **TaskGroup** `transformations`:

Transformations (each in its own task):

- Replace all `null`-like values with `"-"` (object columns)
- Sort by `created_date` (created from the raw `at` column)
- Clean the `content` column (remove emojis/symbols, keep only letters + punctuation)

Final output file:

- `data/output/processed_reviews.csv`

This final task declares an **outlet Dataset**:

- `file:///opt/airflow/data/output/processed_reviews.csv`

### DAG 2: `reviews_load_to_mongo_dag`

- Scheduled by the Dataset.
- When `processed_reviews.csv` is updated by DAG 1, DAG 2 loads the CSV into MongoDB.

---

## 6) Required MongoDB queries (MongoDB Compass ➜ Aggregations)

> Collection name below assumes: `airflow_reviews.reviews`

### 6.1 Top 5 frequently occurring comments

```js
[
  { $match: { content: { $nin: ["-", ""] } } },
  { $group: { _id: "$content", count: { $sum: 1 } } },
  { $sort: { count: -1 } },
  { $limit: 5 }
]
```

### 6.2 All entries where `content` is less than 5 characters

```js
[
  {
    $match: {
      $expr: { $lt: [ { $strLenCP: "$content" }, 5 ] }
    }
  }
]
```

### 6.3 Average rating for each day (day key must be timestamp/date type)

```js
[
  {
    $match: {
      created_date: { $type: "date" },
      score: { $type: "number" }
    }
  },
  {
    $group: {
      _id: {
        $dateTrunc: { date: "$created_date", unit: "day" }
      },
      avg_score: { $avg: "$score" },
      n: { $sum: 1 }
    }
  },
  { $sort: { _id: 1 } }
]
```

---

## 7) DAG screenshot

Open Airflow ➜ **Graphs** view for each DAG and save screenshots into `docs/`.

Then embed them here, e.g.:

```md
![Transform DAG](docs/transform_dag.png)
![Load DAG](docs/load_dag.png)
```

---

## 8) Push to GitHub

```bash
git init
git add .
git commit -m "Airflow ➜ Pandas ➜ MongoDB pipeline"

git remote add origin https://github.com/<your-user>/<your-repo>.git
git push -u origin main
```

---

## Notes

- The file provided in this assignment (example: `tiktok_google_play_reviews.csv`) should be copied/renamed to `data/input/tiktok_google_play_reviews.csv`.
- Re-running the loader DAG may encounter duplicates; the loader creates a unique index on `reviewId` and ignores duplicate-key errors.
