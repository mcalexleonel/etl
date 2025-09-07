"""
Padua Solutions | Sydney, Australia
Morningstar ETL Pipeline
Version: 1.1
Date: 5 June 2025
Author: Alex Martinez <alex.martinez@paduasolutions.com>

Description:
    This script serves as the entry point for the Morningstar ETL pipeline. It supports
    full ETL execution, partial API-specific execution, scheduled execution, and
    information display mode. The process extracts, transforms, and loads data from
    Morningstar APIs into a PostgreSQL database and sends notification emails upon success/failure.

Usage:
    python main.py --mode run-once             # Run the ETL process once
    python main.py --mode schedule             # Start the ETL scheduler
    python main.py --mode partial --apis A B   # Run selected APIs only
    python main.py --mode info                 # Print system information

Environment Variables Required:
    SENTRY_DSN
    MORNINGSTAR_UNIVERSE_ID
    MORNINGSTAR_ACCESS_CODE
    ETL_USER (optional, defaults to 'system')

Dependencies:
    - Python 3.9+
    - schedule
    - sqlalchemy
    - pandas
    - dotenv
    - email notifier (custom module)
    - docker-compatible runtime (optional for containerization)

Logging:
    Logs are written to `etl_log.log` and printed to stdout.

License:
    Proprietary. All rights reserved to Padua Solutions.

Changelog:
    v1.0 - Initial version (May 2025)
    v1.1 - Added partial ETL support and improved logging (June 2025)

"""

import os
import argparse
import schedule
import time
import logging
from datetime import datetime
from etl import run_morningstar
from conn import CheckConnection
from utils import signature, GenStartTables
from logger import logger

import sentry_sdk
from dotenv import load_dotenv

load_dotenv()

sentry_sdk.init(
    dsn=os.getenv('SENTRY_DSN'),  # Replace with your actual Sentry DSN
    traces_sample_rate=1.0,  # Adjust if needed for performance tracing
    environment="production",  # Or "staging", "dev", etc.
    release="morningstar-etl@1.1"
)

# # Configure logging
# logging.basicConfig(
#     level=logging.INFO,
#     format='%(asctime)s - %(levelname)s - %(message)s',
#     handlers=[
#         logging.FileHandler('etl_log.log'),
#         logging.StreamHandler()
#     ]
# )
# logger = logging.getLogger(__name__)


def get_Config():
    """Retrieve credentials from environment variables"""
    config = {
        'universe_id': os.getenv('MORNINGSTAR_UNIVERSE_ID'),
        'access_code': os.getenv('MORNINGSTAR_ACCESS_CODE'),
        'create_user': os.getenv('ETL_USER'),
        'backoff': int(os.getenv('BACKOFF', 3)),
        'time_backoff': int(os.getenv('TIME_BACKOFF', 10)),
        'limit_extraction': int(os.getenv('LIMIT_EXTRACTION', 3)),
    }
    
    if not config['universe_id'] or not config['access_code']:
        raise ValueError("Missing required environment variables: MORNINGSTAR_UNIVERSE_ID and MORNINGSTAR_ACCESS_CODE")
    
    return config

def run_etl():
    """Run the complete ETL process"""   
    try:
        logger.info("Starting ETL process...")
        config = get_Config()

        # Run the full ETL process

        run_morningstar(config)

        logger.info("ETL process completed successfully")
    except Exception as e:
        logger.error(f"ETL process failed: {str(e)}", exc_info=True)
        sentry_sdk.capture_exception(e)
        raise

def run_partial_etl(apis_to_run):
    """Run ETL for specific APIs only"""
    try:
        logger.info(f"Starting partial ETL process for APIs: {', '.join(apis_to_run)}")
        config = get_Config()
        
        # Run extraction for specified APIs
        run_morningstar(config, apis_to_run)
        
        logger.info("Partial ETL process completed successfully")
    except Exception as e:
        logger.error(f"Partial ETL process failed: {str(e)}", exc_info=True)
        raise

def schedule_etl():
    """Schedule the ETL process to run every weekly"""
    # Schedule to run every 7 days at 2 AM
    # schedule.every(10).minutes.do(lambda: run_etl(notifier))
    # schedule.every().day.at("10:15").do(lambda: run_etl(notifier))
    # schedule.every(7).days.at("02:00").do(lambda: run_etl(notifier))
    schedule.every().monday.at("02:00").do(lambda: run_etl())
    
    logger.info("ETL scheduler started. Will run every weekly at 2 AM.")
    
    while True:
        schedule.run_pending()
        time.sleep(60)  # Check every minute

def initialize_database(force=True):
    """Create tables using the SQL schema file"""

    from conn import db_name, get_engine, list_tables_db, append_table_from_dataframe, DropTables_DB
    

    engine = get_engine()
    sql_path = os.path.abspath(os.path.join(os.path.dirname(__file__), 'sql', 'init_db.sql'))

    if not os.path.exists(sql_path):
        logger.error("SQL schema file not found.")
        return
    
    requirement_tables, dfAPIs, dfTables = GenStartTables()
    db_tablesList = list_tables_db()
    
    intersecting_tables = list(set(requirement_tables).intersection(db_tablesList))
    
    if not force and intersecting_tables:
        logger.error("Database contains tables that conflict with the required schema. Use --force to drop and reinitialize.")
        return
    
    # Drop only tables that intersect with required ones
    if intersecting_tables:

        DropTables_DB(intersecting_tables)

    with open(sql_path, 'r') as f:
        sql_commands = f.read()

    with engine.connect() as conn:
        try:
            # Get raw psycopg2 connection from SQLAlchemy engine
            raw_connection = conn.connection
            with raw_connection.cursor() as cursor:
                cursor.execute(sql_commands)
            raw_connection.commit()
            logger.info("Database initialized successfully from init_db.sql")
        except Exception as e:
            logger.error(f"Database initialization failed: {e}", exc_info=True)
            sentry_sdk.capture_exception(e)
            return


    # Load Tables in database using dataframes
    append_table_from_dataframe(dfAPIs, 'APIs', db_name)
    append_table_from_dataframe(dfTables, 'APIs_Tables', db_name)

def info_etl():
    var ="""
    Morningstar ETL Pipeline 
    Version: 1.1 | Date: 5 June 2025
    Author: Alex Martinez
    Organization: Padua Solutions

    Description: Docker containerized ETL pipeline that extracts data from Morningstar APIs, transforms it, and loads it into a database, 
    complete with email notifications and weekly scheduling.
    
    APIs available:
        - PortfolioBreakdown_AUSSurveyedAssetAllocation'
        - PortfolioBreakdown_APRASurveryedAssetAllocation'
        - PortfolioBreakdown_AssetAllocationAUS'
        - Fundamentals_FundshareClass'
        - Fundamentals_APRAInvestmentStrategy'
        - Fundamentals_PlatformBasicInfo'
        - Fundamentals_TargetStrategicAssetAllocation'
        - Fundamentals_TradingExchangeSetailsV2'
        - FeeAndExpenses_AnnualReportFees'
        - FeeAndExpenses_AnnualReportFeesCategory'
        - FeeAndExpenses_AUSFinancialYearEndFeeV2'
        - FeeAndExpenses_AUSPDSFeeV2'
        - FeeAndExpenses_ProspectusFee'
        - RiskAndMeasures_RiskMeasures'
        - RiskAndMeasures_RiskMeasuresCategory'
        - RiskAndMeasures_RiskMeasures_BroadassetClassCategory'
        - RiskAndMeasures_RelativeRiskMeasures_BroadassetClass'
        - RiskAndMeasures_MPTStatistics'
        - TrainingMonthEndPerformance_TrainingTotalReturns'
        - TrainingMonthEndPerformance_TrainingTotalReturnsCategory'

    Execution Modes:
        - Manual Run (default)	docker-compose run --rm etl python main.py --mode run-once
        - Scheduled	docker-compose up -d
        - Partial ETL	docker-compose run --rm etl python main.py --mode partial --apis API1 API2
        - Container Info.	docker-compose run --rm etl python main.py --mode info

    """
    print(var)
    
def main():

    success_conn = CheckConnection.db_status()
    
    parser = argparse.ArgumentParser(description='Morningstar ETL Process')
    parser.add_argument(
        '--mode', 
        choices=['run-once', 'schedule', 'partial', 'info', 'init-db'],
        default='run-once',
        help='Execution mode: run once (default), schedule weekly, partial ETL, or initialize database'
    )
    parser.add_argument(
        '--apis',
        nargs='+',
        help='List of APIs to run for partial ETL mode'
    )
    parser.add_argument(
        '--force',
        action='store_true',
        help='Force reinitialization by dropping existing tables that conflict with required schema'
    )
    
    args = parser.parse_args()

    from sentry_sdk import set_context, set_user
    set_user({"username": os.getenv("ETL_USER", "system")})
    set_context("etl", {
        "mode": args.mode,
        "start_time": str(datetime.now())
    })
        
    try:
        dispatch = {
            'run-once': lambda: run_etl(),
            'schedule': lambda: schedule_etl(),
            'partial': lambda: run_partial_etl(args.apis,) if args.apis else parser.print_help(),
            'info': info_etl,
            'init-db': lambda: initialize_database(force=args.force),
        }

        dispatch.get(args.mode, parser.print_help)()
    except Exception as e:
        logger.error(f"ETL process failed: {str(e)}", exc_info=True)
        sentry_sdk.capture_exception(e)
        exit(1)


if __name__ == "__main__":
    signature()
    main()

