# Weather Data ETL Pipeline 🌦️

## Overview
This project is an **ETL (Extract, Transform, Load) pipeline** built with **Apache Airflow**. It automates the process of fetching real-time weather data from an external API, cleaning and transforming it into a structured format, and then loading it into a **PostgreSQL database** for further analysis and visualization.  

The project was initialized using the Astronomer CLI (`astro dev init`) and extended to include custom weather data pipelines.

---

## How It Works (ETL Flow)

1. **Extract**  
   - Connects to a weather API (e.g., OpenWeatherMap).  
   - Retrieves **current weather conditions** and **24-hour forecast data**.  

2. **Transform**  
   - Cleans raw JSON response.  
   - Selects relevant fields (temperature, humidity, wind speed, weather condition, timestamp).  
   - Converts units/formats (e.g., Kelvin → Celsius, UNIX timestamps → readable datetime).  

3. **Load**  
   - Loads processed data into a **PostgreSQL database**.  
   - Supports incremental updates so the database always has the latest weather info.  

4. **Automation**  
   - The pipeline runs on a **daily schedule** (configurable in the DAG).  
   - Ensures up-to-date weather records for analytics and reporting.  

---

## Project Structure

- **dags/** → Contains Airflow DAGs.  
  - `weather_forecast_dag.py`: Main DAG for the ETL pipeline.  

- **include/** → Placeholder for supporting files (SQL scripts, configs).  

- **plugins/** → Custom or community plugins for Airflow (currently empty).  

- **requirements.txt** → Python dependencies (`requests`, `pandas`, `apache-airflow-providers-postgres`).  

- **tests/** → Unit tests for DAG validation and data integrity.  

- **Dockerfile** → Defines the containerized environment with Airflow runtime.  

- **airflow_settings.yaml** → Local configuration for Airflow Connections, Variables, and Pools.  

---

## Running the Project Locally

Start Airflow locally using:
```bash
astro dev start
````

This spins up the following Docker containers:

* **Postgres** → Airflow’s metadata database
* **Scheduler** → Triggers tasks based on DAG schedule
* **DAG Processor** → Parses and validates DAGs
* **API Server** → Hosts Airflow UI + REST API
* **Triggerer** → Handles deferred tasks

Access the Airflow UI at: [http://localhost:8080](http://localhost:8080)
Postgres DB: `localhost:5432/postgres` (user: `postgres`, password: `postgres`)

---

## Deployment

You can deploy this project to:

* **Astronomer Cloud**
* **Any Airflow-compatible environment (local server, Docker, Kubernetes)**

Deployment to Astronomer is straightforward. See official docs:
👉 [Astronomer Deploy Code Guide](https://www.astronomer.io/docs/astro/deploy-code/)

---

## Example Use Cases

* Track local weather conditions and forecasts.
* Automate reporting for agriculture, logistics, or travel planning.
* Build dashboards (with **Power BI**, **Tableau**, or **Grafana**) using PostgreSQL as the data source.

---

## Contact

Maintained by **Harsh (Ailurophile47)**.

* 💻 GitHub: [Ailurophile47](https://github.com/Ailurophile47)
* 🌐 Open to suggestions, issues, and contributions!

```

---


