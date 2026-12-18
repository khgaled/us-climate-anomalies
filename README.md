# US Climate Anomalies

**Why I built this:** I've always tried my best to be environmentally conscious and wanted a project that can speak to that, especially one targeted at climate change.   

**The Goal:** A dockerized pipeline that loads decades of daily climate data for about 20 U.S. metro areas into PostgreSQL, measures how far today's climate sits from a 1991–2020 baseline, and separates natural year-to-year variability (El Niño / La Niña) from the long-term trend. The transformations will be built and tested with dbt, deeper analysis is done in Python, and results will be explored in a Power BI dashboard.

> **Status: In progress, core ingestion pipeline operational for v1.**
> The Dockerized Python pipeline fetches daily climate data from the
> Open-Meteo API, validates it, and loads it into PostgreSQL. The database
> includes tables for locations, daily observations, ingestion runs, rejects,
> and revisions. Incremental runs are scheduled locally with Windows Task
> Scheduler.
>
> The database currently contains approximately 635,100 daily observations.
> A repeat load fetched approximately 50,000 rows without inserting or
> updating unchanged records.

## Architecture & Data Flow

```mermaid
flowchart TD
    A[Open-Meteo API] -->|Fetch Daily Climate Data| B[Python Ingestion & Validation]
    B -->|Validated Data| C[PostgreSQL]
    C -->|Raw/Revisions/Rejects| D[Power BI Dashboard]
```

## Key Decisions & Trade-offs
- **Idempotent Upserts & Change Detection:**
Prevented duplicate inserts across 50,000 re-fetched rows by implementing idempotent upserts. Revisions are tracked separately to account for ERA5 reanalysis updates without overwriting historical data.

- **Data Lag & Quality Guardrails:**
The pipeline stops six days before the current date to account for the ERA5 data lag. A rejects table quarantines bad records instead of silently dropping them or crashing the pipeline, ensuring data quality.

- **Storage & Indexing Choices:**
PostgreSQL schema is optimized for handling 635k+ time-series rows efficiently, with indexes on key columns like location_id and observation_date to speed up queries.

## Power BI Dashboard Examples

This dashboard explores historical daily climate estimates across selected
U.S. cities, including data center hubs and comparison cities.

**Updated: The screenshot shows an example report as of 12/16/2026**

![Power BI dashboard showing climate trends and city comparisons](assets/image.png)

![Exploration between two cities](assets/image-1.png)

![Exploration on a specific time period](assets/image-2.png)

The dashboard uses data loaded into PostgreSQL by the Python pipeline.
ERA5 values are gridded estimates, not readings from individual weather stations.


## Roadmap
- [x] Core ingestion pipeline operational
- [x] PostgreSQL schema for raw, rejects, and revisions
- [ ] Expand automated tests
- [ ] Build dbt transformations for deeper analysis
- [ ] Separate El Niño/La Niña variability from long-term trends
- [ ] Finalize Power BI dashboard with additional metrics and visuals


## Resources & Acknowledgements
- Weather data provided by [Open-Meteo](https://open-meteo.com/) (Licensed under [CC BY 4.0](https://creativecommons.org))

 _This is for non-commercial use and used for educational purposes_

