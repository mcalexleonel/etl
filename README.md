# Morningstar ETL Pipeline with Docker

![Docker](https://img.shields.io/badge/Docker-2CA5E0?style=for-the-badge&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.9-blue?style=for-the-badge&logo=python)

A containerized ETL pipeline that extracts data from Morningstar APIs, transforms it, and loads it into a database, complete with email notifications and biweekly scheduling.

## Diagram

![alt text](bucket/image.png)

## Key Features

- **Automated Data Extraction**: Fetches data from multiple Morningstar API endpoints
- **Data Transformation**: Cleans, validates, and prepares data for loading
- **Database Integration**: Upserts data (updates existing records and inserts new ones)
- **Notification System**: Configurable email alerts for success/failure states
- **Flexible Scheduling**: Runs automatically every 7 days (adjustable)
- **Containerized Solution**: Easy deployment and consistent environment management
- **Debugging Tools**: Jupyter Notebook integration for development and troubleshooting

## Prerequisites

- Docker Engine 28+ 
- Docker Compose 2.29+
- Valid Morningstar API credentials
- SMTP email credentials (for notifications)
- Python 3.13 (for local development)


# Database Initialization
    The ETL pipeline allows you to initialize the database schema from the SQL file using the following mode:

## Initialize (Safe Mode - No Overwrites)

    - Creates tables only if they do not already exist.

    - If conflicting tables are found, it stops the process with a warning.

    - Safe for environments where existing data should be preserved.

## Force Initialization (Overwrite Mode)

    - Drops only the tables that are required by the pipeline (if they already exist).

    - Recreates the schema from sql/init_db.sql.

    - Loads default API and table metadata.

    - Use with caution: existing data in target tables will be deleted.



## Quick Start (Containerized Deployment)

1. Clone the repository:
   ```bash
   git clone https://github.com/your-repo/morningstar-etl.git
   cd morningstar-etl

2. Create and configure your environment file:

    cp .env.example .env

3. Edit the .env file with your credentials:

    # Morningstar API
    MORNINGSTAR_UNIVERSE_ID=your_universe_id
    MORNINGSTAR_ACCESS_CODE=your_access_code

    # POSTGRES Connection
    ENV_TYPE=docker

    POSTGRES_DATABASE=database_name
    POSTGRES_USER=user_name
    POSTGRES_PASSWORD=user_password
    POSTGRES_PORT=port

    # Email Configuration
    SMTP_SERVER=smtp.gmail.com
    SMTP_USERNAME=your_email@gmail.com
    SMTP_PASSWORD=your_app_password

4. Build and launch the container:

    docker-compose up -d --build

# Local Development Setup

1. Clone the repository (as above)

2. Set up Python virtual environment:

    # Linux
    sudo apt update && sudo apt install python3-venv
    python3 -m venv venv
    source venv/bin/activate
    # Windows
    python -m venv venv
    venv\Scripts\activate

3. .env change to local:

    ENV_TYPE=local

4. Install development dependencies:

    pip install -r requirements_debug.txt

5. Launch Jupyter Notebook for interactive development:

    jupyter notebook



# Execution Options:

## Database Initialization:

    docker-compose run --rm etl python main.py --mode init-db
    docker-compose run --rm etl python main.py --mode init-db --force

## Scheduled Mode (Default)

    docker-compose up -d

## Manual Run:

    docker-compose run --rm etl python main.py --mode run-once

## Partial ETL (specific APIs only):

    docker-compose run --rm etl python main.py --mode partial --apis API1 API2


# Execution Local Setup

## Database Initialization:

    python main.py --mode init-db
    python main.py --mode init-db --force

## Immediate Run:

    python main.py
    # or explicitly:
    python main.py --mode run-once

## Scheduled Mode:

    python main.py --mode schedule

## Partial ETL:

    python main.py --mode partial --apis API1 API2 API3

## Database Initialization:
    The ETL pipeline allows you to initialize the database schema from the SQL file using the following mode:

    python main.py --mode init-db
    python main.py --mode init-db --force


# Logging System

    All operations are logged to both console and etl_log.log file with detailed timestamps and execution details.


# Project Structure

    morningstar/
    │── notebook/                   # Jupyter Notebooks for development
    │   ├── ETL_executor.ipynb      # Primary debugging and execution notebook
    │   ├── schema_creator.ipynb    # Database schema design tool
    │   ├── xml_builder.ipynb       # API request builder
    │── sql/                        
    │   ├── init_db.sql             # Database schema definition
    │   ├── queries.sql             # This file contains queries to check ETL process
    │   ├── dbDiagram.sql           # Visual schema generator
    │── bucket/                     # Supplementary project files
    │   ├── diagrams/               # Architecture diagrams
    │   ├── documentation/          # Project specifications
    │   ├── api_templates/          # XML request templates    
    │── temp_files/                 # Latest extracted data files
    │   ├── api_name.csv           
    │   ├── ...                    
    │── .env                        # Environment configuration
    │── Dockerfile                  
    │── docker-compose.yml          
    ├── main.py                     # Entry point
    ├── etl.py                      # Core ETL logic
    ├── utils.py                    # Helper functions
    ├── emails.py                   # Notification system 
    ├── conn.py                     # Database connectivity 
    ├── requirements.txt            # Python dependencies
    └── etl_log.log/                # Persistent execution logs


# Maintenance & Extensibility

    Clear logging for easy troubleshooting

    Modular design for adding new API endpoints

    Comprehensive error handling with notifications

# For production deployment, consider:

    Using process managers (systemd/supervisord)

    Implementing health checks

    Adding monitoring dashboards

    Setting up CI/CD pipelines



# Suggested Improvements

Add health check endpoints for monitoring

Implement data validation metrics

Include sample API responses in documentation

Add a dry-run mode for testing

Create a dashboard for execution history

Add support for more database backends

Implement retry logic for API calls

Add data quality tests

Include performance benchmarks

Create API documentation for the ETL process itself


