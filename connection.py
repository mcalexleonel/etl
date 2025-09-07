"""
Padua Solutions | Sydney, Australia
Morningstar ETL Pipeline
Version: 1.2 | Date: 28 Aug 2025
Author: Alex Martinez
"""
import os
import sys


import logging
import psycopg2
import sqlparse
import pandas as pd
from datetime import datetime 

from sqlalchemy import create_engine, MetaData
from sqlalchemy.dialects.postgresql import insert as pg_insert 
from sqlalchemy.exc import SQLAlchemyError



class EstablishConnection:
    """Base class to establish PostgreSQL connection"""

    def __init__(self):
        self.host_db = self.select_host()
        self.db_name = os.getenv('POSTGRES_DATABASE')
        self.user_db = os.getenv('POSTGRES_USER')
        self.password_db = os.getenv('POSTGRES_PASSWORD')
        self.port_db = os.getenv('POSTGRES_PORT')
        self.logger = logging.getLogger(__name__)
        self.init_sql_path = self._get_init_path()
    
    def select_host(self):
        """
        Automatically select the correct PostgreSQL host based on:
        - ENV_TYPE variable (preferred)
        - Docker vs Local environment detection
        """
        env_type = os.getenv("ENV_TYPE")
        if not env_type:
            if os.path.exists("/.dockerenv"):
                env_type = "docker"
            elif os.name == "nt":
                env_type = "local"
            else:
                env_type = "linux"

        host_map = {
            "local": os.getenv("POSTGRES_HOST_LOCAL", "localhost"),
            "docker": os.getenv("POSTGRES_HOST_DOCKER", "db"),
            "linux": os.getenv("POSTGRES_HOST_LINUX", "127.0.0.1")
        }
        return host_map.get(env_type)

    def _get_connection(self):
        """Create a PostgreSQL connection."""
        return psycopg2.connect(
            host=self.host_db,
            dbname=self.db_name,
            user=self.user_db,
            password=self.password_db,
            port=self.port_db
        )
    
    def _get_engine(self):
        """Return a SQLAlchemy engine for Pandas queries"""
        return create_engine(
            f"postgresql+psycopg2://{self.user_db}:{self.password_db}@{self.host_db}:{self.port_db}/{self.db_name}"
        )
    
    def _get_init_path(self):
        """
        Obtiene la ruta absoluta de init_db.sql compatible con:
        - Scripts normales (usa __file__)
        - Jupyter Notebooks (usa os.getcwd())
        """
        try:
            # Si estamos ejecutando desde un script
            base_dir = os.path.dirname(os.path.abspath(__file__))
            if not os.path.exists("/.dockerenv"):
                base_dir = os.path.join(base_dir, '..')
        except NameError:
            # Si __file__ no existe (caso Jupyter)
            base_dir = os.path.join(os.getcwd(), '..')

        # Construimos la ruta final del SQL
        sql_path = os.path.join(base_dir, "sql", "init_db.sql")

        if not os.path.exists(sql_path):
            raise FileNotFoundError(f"❌ init_db.sql no encontrado en: {sql_path}")

        return sql_path    

    def query_table_to_dataframe(self, query: str, print_success: bool = True) -> pd.DataFrame:
        """
        Executes a SQL query on the PostgreSQL database and returns the result as a pandas DataFrame.

        Parameters:
            query (str): The SQL query to execute.
            print_success (bool): Whether to log a success message.

        Returns:
            pd.DataFrame: DataFrame containing the query results.
        """
        try:
            # Use a safe managed connection
            with self._get_engine().connect() as conn:
                chunks = pd.read_sql(query, conn, chunksize=50000)
                df = pd.concat(chunks, ignore_index=True)

                if print_success:
                    self.logger.info("✅ Data loaded successfully.")

                return df

        except Exception as e:
            # Log the full stack trace and capture in Sentry (if configured)
            self.logger.error(f"❌ Error executing query: {e}", exc_info=True)
            # try:
            #     import sentry_sdk
            #     sentry_sdk.capture_exception(e)
            # except ImportError:
            #     pass  # Sentry is optional, won't break if not installed
            return pd.DataFrame()  # Return empty DataFrame instead of None for consistency

    def append_table_from_dataframe(self, df: pd.DataFrame, table_name: str, print_success: bool = True):
        """
        Load a DataFrame into the specified PostgreSQL table in Docker.

        Parameters:
        - df (pd.DataFrame): The DataFrame to load.
        - table_name (str): The name of the target table in the PostgreSQL database.
        """

        try:
            with self._get_engine().connect() as conn:
                df.to_sql(
                    table_name,
                    conn,
                    if_exists="append",
                    index=False,
                    method="multi", # Inserta múltiples filas por query
                    chunksize=5000  # Inserta en lotes para mejorar performance
                )

                if print_success:
                    self.logger.info(f"✅ Data successfully appended to '{table_name}'.")
        except Exception as e:
            self.logger.error(f"❌ Failed to append data to '{table_name}': {e}", exc_info=True)
            return None

    def insert_or_update_records_dict(self, data: dict, table_name: str, key_columns: list, schema=None):
        """
        Insert or update records from a dataframe into a PostgreSQL table.

        :param db: Database name
        :param df: pandas DataFrame with data to insert/update
        :param table_name: Target table name
        :param key_columns: List of columns used as unique constraint or primary key
        :param schema: Schema name (optional)
        """
        # Create SQLAlchemy engine
        engine = self._get_engine() 

        # Reflect table metadata
        metadata = MetaData()
        metadata.reflect(bind=engine, schema=schema)
        table_key = f"{schema}.{table_name}" if schema else table_name
        table = metadata.tables.get(table_key)

        if table is None:
            raise ValueError(f"Table '{table_key}' not found in the database.")

        with engine.begin() as conn:
            for row_dict in data:
                stmt = pg_insert(table).values(**row_dict)
                update_dict = {col: stmt.excluded[col] for col in row_dict if col not in key_columns}

                stmt = stmt.on_conflict_do_update(
                    index_elements=key_columns,
                    set_=update_dict
                )

                try:
                    conn.execute(stmt)
                except SQLAlchemyError as e:
                    print(f"Error inserting/updating row: {e}")

class DataBaseStatus(EstablishConnection):
    """Handles PostgreSQL connection and schema validation"""

    def __init__(self):
        super().__init__() 

    def check_db_connection(self, debug=False):
        """Check PostgreSQL connection availability."""
        try:
            conn = self._get_connection()
            conn.close()
            msg = f"✅ Database connection successful → host:{self.host_db} | dbname:{self.db_name} | user:{self.user_db}"
            if debug:
                print(msg)
            else:
                self.logger.info(msg)
            return True
        except psycopg2.OperationalError as e:
            msg = f"❌ Database connection failed → {str(e)}"
            if debug:
                print(msg)
            else:
                self.logger.error(msg, exc_info=True)
            return False

    def _get_current_schema(self):
        """
        Get the current schema from PostgreSQL database.
        Returns a dict with columns, PKs, FKs, UNIQUE.
        """
        schema = {}

        with self._get_connection() as conn:
            with conn.cursor() as cur:
                # Columnas y tipos
                cur.execute("""
                    SELECT table_name, column_name, data_type
                    FROM information_schema.columns
                    WHERE table_schema = 'public'
                    ORDER BY table_name, ordinal_position;
                """)
                for table, column, dtype in cur.fetchall():
                    if table not in schema:
                        schema[table] = {"columns": {}, "primary_keys": [], "foreign_keys": [], "unique_constraints": []}
                    schema[table]["columns"][column] = dtype.split(' ')[0]

                # PKs
                cur.execute("""
                    SELECT tc.table_name, kcu.column_name
                    FROM information_schema.table_constraints AS tc
                    JOIN information_schema.key_column_usage AS kcu
                    ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.constraint_type = 'PRIMARY KEY'
                    AND tc.table_schema = 'public';
                """)
                for table, col in cur.fetchall():
                    if table in schema:
                        schema[table]["primary_keys"].append(col)

                # FKs
                cur.execute("""
                    SELECT tc.table_name, kcu.column_name
                    FROM information_schema.table_constraints AS tc
                    JOIN information_schema.key_column_usage AS kcu
                    ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.constraint_type = 'FOREIGN KEY'
                    AND tc.table_schema = 'public';
                """)
                for table, col in cur.fetchall():
                    if table in schema:
                        schema[table]["foreign_keys"].append(col)

                # UNIQUE
                cur.execute("""
                    SELECT tc.table_name, kcu.column_name
                    FROM information_schema.table_constraints AS tc
                    JOIN information_schema.key_column_usage AS kcu
                    ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.constraint_type = 'UNIQUE'
                    AND tc.table_schema = 'public';
                """)
                for table, col in cur.fetchall():
                    if table in schema:
                        schema[table]["unique_constraints"].append(col)

        return schema

    def _get_expected_schema(self):
        """
        Parse init_db.sql to extract expected schema.
        Matches format of _get_current_schema.
        """
        schema = {}
        mask_db_types = {
            'VARCHAR': 'character',
            'TIMESTAMP': 'timestamp',
            'DECIMAL': 'numeric',
            'INT': 'integer',
            'SERIAL': 'integer',
            'BOOLEAN': 'boolean'
        }

        with open(self.init_sql_path, "r", encoding="utf-8") as f:
            sql_content = f.read()

        statements = sqlparse.split(sql_content)
        for statement in statements:
            stmt = statement.strip()
            if not stmt.upper().startswith("CREATE TABLE"):
                continue

            lines = stmt.splitlines()
            table_name = lines[0].split('"')[1]
            schema[table_name] = {"columns": {}, "primary_keys": [], "foreign_keys": [], "unique_constraints": []}

            for line in lines[1:]:
                line = line.strip().rstrip(",")
                if not line or line in (")", ");"):
                    continue

                upper_line = line.upper()

                # PRIMARY KEY
                if upper_line.startswith("PRIMARY KEY"):
                    pk_cols = line[line.find("(") + 1:line.find(")")].replace('"', '').split(',')
                    schema[table_name]["primary_keys"].extend([c.strip() for c in pk_cols])
                    continue

                # UNIQUE
                if upper_line.startswith("UNIQUE"):
                    uq_cols = line[line.find("(") + 1:line.find(")")].replace('"', '').split(',')
                    schema[table_name]["unique_constraints"].extend([c.strip() for c in uq_cols])
                    continue

                # FOREIGN KEY
                if upper_line.startswith("FOREIGN KEY"):
                    fk_cols = line[line.find("(") + 1:line.find(")")].replace('"', '').split(',')
                    schema[table_name]["foreign_keys"].extend([c.strip() for c in fk_cols])
                    continue

                # Columnas normales
                parts = line.split()
                col_name = parts[0].replace('"', '')
                col_type = " ".join([p for p in parts[1:] if p.upper() not in ("PRIMARY", "UNIQUE", "REFERENCES", "CONSTRAINT", "DEFAULT", "NOT", "NULL")])

                # Normalizar tipo
                dtype_normalized = next((mask_db_types[tag] for tag in mask_db_types if tag in col_type.upper()), col_type)
                schema[table_name]["columns"][col_name] = dtype_normalized

        return schema

    def check_db_schema(self, debug=False):
        """
        Validate that the database schema matches init_db.sql.
        Compares tables, columns, and column types.
        """
        try:
            expected = self._get_expected_schema()
            current = self._get_current_schema()

            missing_tables = []
            missing_columns = {}
            type_mismatches = {}

            for table in expected:
                if table not in current:
                    missing_tables.append(table)
                    continue

                expected_cols = expected[table]["columns"]
                current_cols = current[table]["columns"]

                # Missing columns
                diff_missing = set(expected_cols.keys()) - set(current_cols.keys())
                if diff_missing:
                    missing_columns[table] = list(diff_missing)

                # Type mismatches
                for col, expected_type in expected_cols.items():
                    if col in current_cols:
                        current_type = current_cols[col]
                        if expected_type.lower() != current_type.lower():
                            type_mismatches.setdefault(table, {})[col] = (expected_type, current_type)

            all_good = not (missing_tables or missing_columns or type_mismatches)

            msg = "✅ Database schema is fully synchronized with init_db.sql" if all_good \
                else f"⚠️ Schema differences:\nMissing Tables: {missing_tables}\nMissing Columns: {missing_columns}\nType Mismatches: {type_mismatches}"

            if debug:
                print(msg)
            else:
                self.logger.info(msg if all_good else msg)
            return all_good

        except Exception as e:
            msg = f"❌ Error validating schema: {str(e)}"
            if debug:
                print(msg)
            else:
                self.logger.error(msg, exc_info=True)
            return False

    def db_status(self, debug=False):
        """Validates DB connection + schema, exits on failure."""
        connection_ok = self.check_db_connection(debug=debug)
        schema_ok = self.check_db_schema(debug=debug) if connection_ok else False

        if not connection_ok or not schema_ok:
            msg = "🚨 Fatal: Database is not ready. Stopping execution."
            if debug:
                print(msg)
            else:
                self.logger.critical(msg)
            sys.exit(1)

        msg = "✅ Database is ready and schema is valid."
        if debug:
            print(msg)
        else:
            self.logger.info(msg)

class DataBaseBuilder(EstablishConnection):
    """Handles PostgreSQL connection and schema validation"""
    def __init__(self):
        super().__init__() 
        self.ls_tables = ['FeeAndExpenses_AUSFinancialYearEndFeeV2',
        'FeeAndExpenses_AUSPDSFeeV2',
        'FeeAndExpenses_AnnualReportFees',
        'FeeAndExpenses_AnnualReportFeesCategory',
        'FeeAndExpenses_ProspectusFee',
        'Fundamentals_APRAInvestmentStrategy_Allocations',
        'Fundamentals_APRAInvestmentStrategy_HedgeFunds',
        'Fundamentals_FundshareClass',
        'Fundamentals_PlatformBasicInfo',
        'Fundamentals_TargetStrategicAssetAllocation',
        'Fundamentals_TradingExchangeSetailsV2',
        'PortfolioBreakdown_APRASurveryedAssetAllocation',
        'PortfolioBreakdown_AUSSurveyedAssetAllocation',
        'PortfolioBreakdown_AssetAllocationAUS',
        'RiskAndMeasures_MPTStatistics',
        'RiskAndMeasures_RelativeRiskMeasures_BroadassetClass',
        'RiskAndMeasures_RiskMeasures',
        'RiskAndMeasures_RiskMeasuresCategory',
        'RiskAndMeasures_RiskMeasures_BroadassetClassCategory',
        'TrainingMonthEndPerformance_TrainingTotalReturns',
        'TrainingMonthEndPerformance_TrainingTotalReturnsCategory']

    def _drop_tables(self, tables_to_remove):
        """
        Drop all tables in the 'public' schema of the given database,
        except those listed in ls_tables.
        """
        cur = None
        conn = None

        try:
            conn = self._get_connection()
            conn.autocommit = True
            cur = conn.cursor()

            table_condition = ""
            if tables_to_remove:
                table_condition = "AND tablename IN ({})".format(
                    ", ".join(["'%s'" % table for table in tables_to_remove])
                )

            sql = f"""
            DO $$ DECLARE
                r RECORD;
            BEGIN
                FOR r IN (
                    SELECT tablename
                    FROM pg_tables
                    WHERE schemaname = 'public'
                    {table_condition}
                ) LOOP
                    EXECUTE 'DROP TABLE IF EXISTS public.' || quote_ident(r.tablename) || ' CASCADE';
                END LOOP;
            END $$;
            """

            cur.execute(sql)
            self.logger.info(f"Database '{self.db_name}' successfully dropped {len(tables_to_remove)} table(s).")

        except Exception as e:
            self.logger.error(f"Error dropping tables: {e}", exc_info=True)

        finally:
            if cur:
                cur.close()
            if conn:
                conn.close()

    def _gen_init_tables(self):

        ls_apis = ['_'.join(api.split('_')[:2]) if 'Allocations'in api or 'HedgeFunds' in api else api for api in self.ls_tables]

        dfTables = pd.DataFrame({'table_name':self.ls_tables,'api_name':ls_apis})

        dfTables['num_records'] = 0
        dfTables['num_create'] = 0
        dfTables['num_update'] = 0
        dfTables['num_reopen'] = 0
        dfTables['num_close'] = 0

        dfTables['success'] = False

        dfTables['create_user'] = os.getenv('ETL_USER')
        dfTables['create_datetime'] = datetime.now()
        dfTables['update_datetime'] = datetime.now()
        dfTables['reload_datetime'] = datetime.now()
        dfTables['error_description'] = 'Starting table'

        ls_apis = sorted(list(set(ls_apis)))
        dfAPIs = pd.DataFrame({'api_name':ls_apis})

        dfAPIs['success'] = False
        dfAPIs['is_active'] = True

        dfAPIs['create_user'] = os.getenv('ETL_USER')
        dfAPIs['create_datetime'] = datetime.now()
        dfAPIs['update_datetime'] = datetime.now()
        dfAPIs['reload_datetime'] = datetime.now()
        dfAPIs['error_description'] = 'Starting table'

        requirement_tables = ["APIs","APIs_Tables"] + dfTables['table_name'].to_list()


        return requirement_tables, dfAPIs, dfTables

    def _list_tables_db(self):

        cursor = None
        conn = None
        
        try:
            conn = self._get_connection()
            cursor = conn.cursor()
            # Query for tables
            cursor.execute("""
                SELECT  table_name
                FROM information_schema.tables
                WHERE table_type = 'BASE TABLE' AND table_schema NOT IN ('pg_catalog', 'information_schema');
            """)
            tables = cursor.fetchall()
            tables = [fetch[0] for fetch in tables]
        except Exception as e:
            print("Error:", e)
            tables = []
        finally:
            cursor.close()
            conn.close()

        return  tables

    def initialize_database(self, force=True):
        """Create tables using the SQL schema file"""

        engine = self._get_engine()
        sql_path = self.init_sql_path

        if not os.path.exists(sql_path):
            self.logger.error("SQL schema file not found.")
            return
        
        requirement_tables, dfAPIs, dfTables = self._gen_init_tables()
        db_tablesList = self._list_tables_db()
        
        intersecting_tables = list(set(requirement_tables).intersection(db_tablesList))
        
        if not force and intersecting_tables:
            self.logger.error("Database contains tables that conflict with the required schema. Use --force to drop and reinitialize.")
            return
        
        # Drop only tables that intersect with required ones
        if intersecting_tables:

            self._drop_tables(intersecting_tables)

        with open(sql_path, 'r') as f:
            sql_commands = f.read()

        with engine.connect() as conn:
            try:
                # Get raw psycopg2 connection from SQLAlchemy engine
                raw_connection = conn.connection
                with raw_connection.cursor() as cursor:
                    cursor.execute(sql_commands)
                raw_connection.commit()
                self.logger.info("Database initialized successfully from init_db.sql")
            except Exception as e:
                self.logger.error(f"Database initialization failed: {e}", exc_info=True)
                # sentry_sdk.capture_exception(e)
                raise e


        # Load Tables in database using dataframes
        self.append_table_from_dataframe(dfAPIs, 'APIs')
        self.append_table_from_dataframe(dfTables, 'APIs_Tables')


