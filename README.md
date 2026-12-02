# PySpark Pagila Analytics

A data analytics project built with **Python, Apache Spark (PySpark), and PostgreSQL**.

The project uses the Pagila sample database to practice data processing and analytical queries with PySpark. It includes seven tasks involving table joins, aggregations, filtering, window functions, and ranking.

## Technologies

- Python
- Apache Spark
- PySpark
- PostgreSQL
- JDBC
- Docker
- python-dotenv

## Project Structure

```text
pyspark-pagila/
│
├── tasks/
│   ├── __init__.py
│   ├── task_01.py
│   ├── task_02.py
│   ├── task_03.py
│   ├── task_04.py
│   ├── task_05.py
│   ├── task_06.py
│   └── task_07.py
│
├── .env.example
├── .gitignore
├── requirements.txt
├── database.py
├── spark.py
└── main.py
```

## Database

The project uses the **Pagila** sample database, which represents a DVD rental store.

PostgreSQL runs in a Docker container. PySpark retrieves data from PostgreSQL using JDBC.

The following tables are used:

- `actor`
- `address`
- `category`
- `city`
- `customer`
- `film`
- `film_actor`
- `film_category`
- `inventory`
- `payment`
- `rental`

## Tasks

### Task 01 – Movies per Category

Count the number of movies in each category and sort the results in descending order.

**Concepts:** JOIN, GROUP BY, COUNT, ORDER BY.

### Task 02 – Top 10 Most Rented Actors

Find the 10 actors whose movies were rented most frequently.

**Concepts:** Multiple JOINs, GROUP BY, COUNT, ORDER BY, LIMIT.

### Task 03 – Highest Revenue Category

Find the movie category that generated the highest total rental payment amount.

**Concepts:** Multiple JOINs, GROUP BY, SUM, ORDER BY, LIMIT.

### Task 04 – Movies Not in Inventory

Find movie titles that do not have corresponding records in the inventory table.

**Concepts:** LEFT ANTI JOIN, SELECT, ORDER BY.

### Task 05 – Top 3 Actors in the Children Category

Find the top 3 actors who appeared in the most movies in the Children category.

If multiple actors have the same number of movies, all actors with the corresponding rank are included.

**Concepts:** JOIN, FILTER, COUNT DISTINCT, Window Functions, DENSE_RANK.

### Task 06 – Active and Inactive Customers by City

Count active and inactive customers in each city.

A customer is considered active when `customer.active = 1` and inactive when `customer.active = 0`.

Sort the results by the number of inactive customers in descending order.

**Concepts:** JOIN, GROUP BY, SUM, WHEN, ORDER BY.

### Task 07 – Rental Hours by City Group and Category

Find the movie category with the highest total rental duration in two groups of cities:

- Cities starting with the letter "A".
- Cities containing the "-" symbol.

Only completed rentals are considered. Rental duration is calculated in hours using `return_date` and `rental_date`.

If multiple categories have the same maximum rental duration, all of them are included.

**Concepts:** Multiple JOINs, FILTER, WHEN, Date and Time Operations, GROUP BY, Window Functions, DENSE_RANK.

## Installation and Setup

### Prerequisites

Make sure the following tools are installed:

- Python 3.10+
- Java JDK 17 or later
- Docker
- Docker Compose
- Git

Java is required by Apache Spark and must be available in the system PATH. The `JAVA_HOME` environment variable should point to the JDK installation directory.

Check the installations:

```bash
python --version
java -version
docker --version
docker compose version
```

### 1. Start the PostgreSQL database

The Pagila database must be running before executing the PySpark application.

Clone the Pagila database repository if you have not done so already:

```bash
git clone https://github.com/devrimgunduz/pagila.git
```

Navigate to the directory containing the PostgreSQL `docker-compose.yml` file:

```bash
cd pagila
```

Make sure the PostgreSQL service exposes port `5432`:

```yaml
ports:
  - "5432:5432"
```

Both ports are `5432`:
- The first `5432` is the host port.
- The second `5432` is the PostgreSQL port inside the container.

Start the database:

```bash
docker compose up -d
```

Check the running containers:

```bash
docker compose ps
```

Check that PostgreSQL is ready:

```bash
docker exec -it pagila pg_isready -U postgres -d pagila
```

Expected output:

```text
/var/run/postgresql:5432 - accepting connections
```

Check that the database contains tables:

```bash
docker exec -it pagila psql -U postgres -d pagila -c "\dt"
```

Make sure the Pagila tables are present before proceeding.

### 2. Clone the PySpark project

Open a separate terminal and clone this project:

```bash
git clone https://github.com/KseniyaAnd/pyspark-pagila.git
cd pyspark-pagila
```

### 3. Create and activate a virtual environment

Create the virtual environment:

```bash
python -m venv .venv
```

Activate it:

**Windows (PowerShell):**

```powershell
.venv\Scripts\Activate.ps1
```

**Linux / macOS:**

```bash
source .venv/bin/activate
```

### 4. Install Python dependencies

Upgrade pip:

```bash
python -m pip install --upgrade pip
```

Install the project dependencies:

```bash
pip install -r requirements.txt
```

### 5. Configure environment variables

Create a `.env` file in the project root directory using `.env.example` as a template.

**Linux / macOS:**

```bash
cp .env.example .env
```

**Windows (PowerShell):**

```powershell
Copy-Item .env.example .env
```

Configure your PostgreSQL connection details in `.env`:

```env
JDBC_URL=jdbc:postgresql://localhost:5432/pagila
DB_USER=your_postgres_username
DB_PASSWORD=your_postgres_password
DB_DRIVER=org.postgresql.Driver
```

Use the username and password configured for your PostgreSQL Docker container.

### 6. Run the application

Make sure that:

- The Docker container with PostgreSQL is running.
- PostgreSQL is accepting connections.
- The `.env` file contains valid connection settings.
- The virtual environment is activated.

Run the application:

```bash
python main.py
```

All seven tasks will be executed sequentially, and the results will be displayed in the terminal.

## JDBC Driver

Apache Spark requires a PostgreSQL JDBC Driver to connect to the database.

The driver is downloaded automatically through Maven when the SparkSession is initialized. No manual JAR installation is required.

The Spark configuration uses the PostgreSQL JDBC package:

```text
org.postgresql:postgresql:42.7.8
```

An internet connection is required the first time Spark downloads the dependency.

## Troubleshooting

### Java gateway process exited

Make sure Java JDK is installed and `JAVA_HOME` is configured correctly.

Check:

```bash
java -version
echo $JAVA_HOME
```

### PostgreSQL connection refused

Make sure the Docker container is running:

```bash
docker compose ps
```

Check PostgreSQL readiness:

```bash
docker exec -it pagila pg_isready -U postgres -d pagila
```

Check the host port mapping:

```bash
docker port pagila
```

Expected mapping:

```text
5432/tcp -> 0.0.0.0:5432
```

### PostgreSQL JDBC Driver not found

Make sure the SparkSession configuration includes the PostgreSQL JDBC Maven package:

```python
.config("spark.jars.packages", "org.postgresql:postgresql:42.7.8")
```

## Learning Objectives

This project was created to practice and improve knowledge of:

- Working with SparkSession and DataFrames.
- Reading data from PostgreSQL using JDBC.
- Joining multiple tables.
- Filtering and transforming data.
- Grouping and aggregating data.
- Using built-in PySpark SQL functions.
- Working with Window Functions.
- Applying ranking functions such as `DENSE_RANK`.
- Handling date and time calculations.
- Organizing PySpark code into reusable modules.
