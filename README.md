# Open-source tool health pipeline

**[Live dashboard](https://oss-health-pipeline-2gcxtrga4swelmtazc4gty.streamlit.app)**

GitHub stars show how popular a project was, not whether anyone still maintains it. This pipeline processes GitHub's public activity every day to show how actively 63 data and AI tools are being worked on.

It answers three questions:
- Is activity growing or fading?
- Does the work depend on one or two accounts?
- Are issues and pull requests still getting attention?

## What I found

**Nearly half of the public activity on these tools comes from bots:** 48% of 814,244 events from December 7 to 27, 2026. Bots made up more than a quarter of the activity in 43 of the 63 tools. That's a minimum, because it counts only accounts that can be identified as bots. Raw activity partly measures a project's automation, so the dashboard separates bots out.

## How it works

```mermaid
flowchart LR
    A[GitHub events<br/>about 15 GB a day] -->|Python<br/>download, check, filter| B[Raw events for<br/>tracked tools]
    B -->|PySpark<br/>clean| C[Parquet]
    B --> S[(S3)]
    C --> S
    C -->|Python<br/>load| D[(Snowflake)]
    D -->|dbt<br/>model, test| E[Star schema<br/>and metrics]
    E -->|export| F[Streamlit<br/>dashboard]
```

Airflow runs these steps in order every day, with retries, and catches up on any days it missed.

| Step | Tool | What it does |
|---|---|---|
| Ingest | Python | Downloads 24 hourly files, rejects bad ones, and keeps only tracked tools |
| Clean | PySpark | Flattens JSON, removes duplicates, flags bots and writes Parquet |
| Store | S3 | Keeps the raw and cleaned files |
| Load | Snowflake | Replaces each day in a single transaction |
| Model | dbt | Builds a star schema and metrics, with 41 models and checks in each run |
| Schedule | Airflow in Docker | Runs daily, retries failures and backfills past days |
| Show | Streamlit | Reads a small exported file, so it doesn't need the warehouse |

The tables are described in [docs/data_model.md](docs/data_model.md).

## Checking the data

Most of the hard problems were in the data, not the tools.

- **The first source was broken.** GH Archive's files downloaded fine but held about 3,300 events an hour instead of hundreds of thousands, with no pushes. I switched to [OpenDigger](https://github.com/X-lab2017/open-digger).
- **The second source had a gap.** A check on event counts stopped my backfill, because files from November 3 to December 2, 2026 were missing about half their events. Loading them would have made every tool appear to double its activity in December. History starts on December 7 instead.
- **Some dates are wrong.** For 96 of the 128 pull requests I could check that were closed without merging, GitHub's event date didn't match the real closing time. The models use the hour the event was collected instead.
- **Pushes arrive up to three days late,** so only complete weeks are compared.
- **It captures about 92% of pull requests,** based on ten spot checks against GitHub's own counts.

## Limits

- An account isn't always a person. Some people run AI agents through their personal accounts.
- Low activity can mean a tool is finished, not dying.
- The history is short and includes the December holidays.
- Airflow runs on my laptop, so the daily run needs it to be on.

There's no single health score, because the right weighting depends on what you need from a tool.

## Is it over-engineered?

Yes, on purpose. After filtering, a day is about 40,000 events, which DuckDB and a simple scheduled job could handle. I used Spark, Snowflake and Airflow to learn the pattern companies use for larger data. Cloud costs so far have been covered by free credits.

## Run it yourself

The dashboard needs only Python 3.12:

```bash
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```

The full pipeline also needs Java 17, Docker, and AWS and Snowflake accounts. Copy `.env.example` to `.env` and fill it in, run `snowflake/prepare_setup.sh` to set up Snowflake, then start Airflow with `bash airflow/start.sh`. Some names, such as the AWS profile, are specific to my setup.

To run the tests:

```bash
pip install -r requirements.txt
pytest
```
