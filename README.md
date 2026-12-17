# US Climate Anomalies

**Why I built this:** I've always tried my best to be environmentally conscious and wanted a project that can speak to that, especially one targeted at climate change. At the same time, I also wanted to build a project that improves my DE skills and time-series analysis on a topic I care about.   

**The Goal:** A dockerized pipeline that loads decades of daily climate data for about 20 U.S. metro areas into PostgreSQL, measures how far today's climate sits from a 1991–2020 baseline, and separates natural year-to-year variability (El Niño / La Niña) from the long-term trend. The transformations will be built and tested with dbt, deeper analysis is done in Python, and results will be explored in a Power BI dashboard.

> **Status: In progress, core ingestion pipeline operational.**
> The Dockerized Python pipeline fetches daily climate data from the
> Open-Meteo API, validates it, and loads it into PostgreSQL. The database
> includes tables for locations, daily observations, ingestion runs, rejects,
> and revisions. Incremental runs are scheduled locally with Windows Task
> Scheduler.
>
> The database currently contains approximately 635,100 daily observations.
> A repeat load fetched approximately 50,000 rows without inserting or
> updating unchanged records.
>
> **Next:** Expand automated tests, build the Power BI dashboard, and add
> dbt transformations and statistical analysis in a future phase.

## Power BI Dashboard Examples

This dashboard explores historical daily climate estimates across selected
U.S. cities, including data center hubs and comparison cities.

**Updated: The screenshot shows an example report as of 12/15/2026**

Pipeline intentionally stops six days before the day it runs to account for the delay in ERA5 data becoming available.

![Power BI dashboard showing climate trends and city comparisons](assets/image-1.png)

![Miami](assets/image.png)

![Alaska](assets/image-2.png)

The dashboard uses data loaded into PostgreSQL by the Python pipeline.
ERA5 values are gridded estimates, not readings from individual weather stations.

### Resources & Acknowledgements
- Weather data provided by [Open-Meteo](https://open-meteo.com/) (Licensed under [CC BY 4.0](https://creativecommons.org))

 _This is for non-commercial use and used for educational purposes_

