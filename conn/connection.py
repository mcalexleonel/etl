"""
Padua Solutions | Sydney, Australia
Morningstar ETL Pipeline
Version: 1.2 (refactor) | Date: 28 Aug 2025
Author: Alex Martinez
"""
from __future__ import annotations

import os
import sys
import logging
from typing import Any, Dict, Iterable, List, Optional, Tuple

import psycopg2
import sqlparse
import pandas as pd
from datetime import datetime

from sqlalchemy import create_engine, MetaData
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError


class EstablishConnection:
    """Base class to establish PostgreSQL connection"""

    def __init__(self) -> None:
        self.host_db = self.select_host()
        self.db_name = os.getenv("POSTGRES_DATABASE")
        self.user_db = os.getenv("POSTGRES_USER")
        self.password_db = os.getenv("POSTGRES_PASSWORD")
        self.port_db = os.getenv("POSTGRES_PORT")
        self.logger = logging.getLogger(__name__)
        self.init_sql_path = self._get_init_path()

    def select_host(self) -> str:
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
            "linux": os.getenv("POSTGRES_HOST_LINUX", "127.0.0.1"),
        }
        return host_map.get(env_type, "127.0.0.1")

    def _get_connection(self):
        """Create a PostgreSQL connection."""
        return psycopg2.connect(
            host=self.host_db,
            dbname=self.db_name,
            user=self.user_db,
            password=self.password_db,
            port=self.port_db,
        )

    def _get_engine(self):
        """Return a SQLAlchemy engine for Pandas/SQL use."""
        return create_engine(
            f"postgresql+psycopg2://{self.user_db}:{self.password_db}@{self.host_db}:{self.port_db}/{self.db_name}",
            pool_pre_ping=True,
            future=True,
        )

    def _get_init_path(self) -> str:
        """
        Get absolute path to sql/init_db.sql compatible with:
        - Normal scripts (uses __file__)
        - Jupyter Notebooks (uses os.getcwd())
        """
        try:
            base_dir = os.path.dirname(os.path.abspath(__file__))
            if not os.path.exists("/.dockerenv"):
                base_dir = os.path.join(base_dir, "..")
        except NameError:
            base_dir = os.path.join(os.getcwd(), "..")

        sql_path = os.path.join(base_dir, "sql", "init_db.sql")
        if not os.path.exists(sql_path):
            raise FileNotFoundError(f"❌ init_db.sql no encontrado en: {sql_path}")
        return sql_path

    # -------------------- Query helpers --------------------
    def query_table_to_dataframe(self, query: str, print_success: bool = True) -> pd.DataFrame:
        """
        Executes a SQL query and returns the result as a pandas DataFrame.
        Uses a managed connection and returns an empty DataFrame on failure.
        """
        try:
            with self._get_engine().connect() as conn:
                # Efficient for large reads
                chunks = pd.read_sql(query, conn, chunksize=50_000)
                df = pd.concat(chunks, ignore_index=True)
                if print_success:
                    self.logger.info("✅ Data loaded successfully.")
                return df
        except Exception as e:
            self.logger.error(f"❌ Error executing query: {e}", exc_info=True)
            return pd.DataFrame()

    def append_table_from_dataframe(self, df: pd.DataFrame, table_name: str, print_success: bool = True) -> bool:
        """Append a DataFrame to a PostgreSQL table safely and efficiently."""
        if df is None or df.empty:
            self.logger.warning(f"⚠️ No data to append to '{table_name}'. Skipping.")
            return False
        try:
            with self._get_engine().connect() as conn:
                df.to_sql(
                    table_name,
                    conn,
                    if_exists="append",
                    index=False,
                    method="multi",
                    chunksize=5_000,
                )
            if print_success:
                self.logger.info(f"✅ Data successfully appended to '{table_name}'.")
            return True
        except Exception as e:
            self.logger.error(f"❌ Failed to append data to '{table_name}': {e}", exc_info=True)
            return False

    def insert_or_update_records_dict(self, data: Iterable[Dict[str, Any]], table_name: str, key_columns: List[str], schema: Optional[str] = None,) -> int:
        """
        Upsert records (list[dict]) into a PostgreSQL table using ON CONFLICT.
        Returns number of rows affected.
        """
        engine = self._get_engine()

        metadata = MetaData()
        metadata.reflect(bind=engine, schema=schema)
        table_key = f"{schema}.{table_name}" if schema else table_name
        table = metadata.tables.get(table_key)
        if table is None:
            raise ValueError(f"Table '{table_key}' not found in the database.")

        affected = 0
        try:
            with engine.begin() as conn:
                for row_dict in data:
                    stmt = pg_insert(table).values(**row_dict)
                    update_dict = {col: stmt.excluded[col] for col in row_dict if col not in key_columns}
                    stmt = stmt.on_conflict_do_update(index_elements=key_columns, set_=update_dict)
                    conn.execute(stmt)
                    affected += 1
        except SQLAlchemyError as e:
            self.logger.error("Error inserting/updating row", exc_info=True)
            raise
        return affected

class DataBaseStatus(EstablishConnection):
    """Handles PostgreSQL connection and schema validation"""

    def __init__(self) -> None:
        super().__init__()

    def check_db_connection(self, debug: bool = False) -> bool:
        """Check PostgreSQL connection availability."""
        try:
            with self._get_connection() as conn:
                with conn.cursor() as _:
                    pass
            msg = (
                f"✅ Database connection successful → host:{self.host_db} | dbname:{self.db_name} | user:{self.user_db}"
            )
            (print if debug else self.logger.info)(msg)
            return True
        except psycopg2.OperationalError as e:
            msg = f"❌ Database connection failed → {str(e)}"
            (print if debug else self.logger.error)(msg, exc_info=not debug)
            return False

    def _get_current_schema(self) -> Dict[str, Dict[str, Any]]:
        """Get current schema: columns, PKs, FKs, UNIQUE (public schema)."""
        schema: Dict[str, Dict[str, Any]] = {}
        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_name, column_name, data_type
                    FROM information_schema.columns
                    WHERE table_schema = 'public'
                    ORDER BY table_name, ordinal_position;
                    """
                )
                for table, column, dtype in cur.fetchall():
                    schema.setdefault(
                        table,
                        {"columns": {}, "primary_keys": [], "foreign_keys": [], "unique_constraints": []},
                    )
                    schema[table]["columns"][column] = dtype.split(" ")[0]

                cur.execute(
                    """
                    SELECT tc.table_name, kcu.column_name
                    FROM information_schema.table_constraints AS tc
                    JOIN information_schema.key_column_usage AS kcu
                    ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.constraint_type = 'PRIMARY KEY'
                    AND tc.table_schema = 'public';
                    """
                )
                for table, col in cur.fetchall():
                    if table in schema:
                        schema[table]["primary_keys"].append(col)

                cur.execute(
                    """
                    SELECT tc.table_name, kcu.column_name
                    FROM information_schema.table_constraints AS tc
                    JOIN information_schema.key_column_usage AS kcu
                    ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.constraint_type = 'FOREIGN KEY'
                    AND tc.table_schema = 'public';
                    """
                )
                for table, col in cur.fetchall():
                    if table in schema:
                        schema[table]["foreign_keys"].append(col)

                cur.execute(
                    """
                    SELECT tc.table_name, kcu.column_name
                    FROM information_schema.table_constraints AS tc
                    JOIN information_schema.key_column_usage AS kcu
                    ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.constraint_type = 'UNIQUE'
                    AND tc.table_schema = 'public';
                    """
                )
                for table, col in cur.fetchall():
                    if table in schema:
                        schema[table]["unique_constraints"].append(col)
        return schema

    def _get_expected_schema(self) -> Dict[str, Dict[str, Any]]:
        """Parse init_db.sql to extract expected schema (matches _get_current_schema format)."""
        schema: Dict[str, Dict[str, Any]] = {}
        mask_db_types = {
            "VARCHAR": "character",
            "TIMESTAMP": "timestamp",
            "DECIMAL": "numeric",
            "INT": "integer",
            "SERIAL": "integer",
            "BOOLEAN": "boolean",
        }

        with open(self.init_sql_path, "r", encoding="utf-8") as f:
            sql_content = f.read()

        statements = sqlparse.split(sql_content)
        for statement in statements:
            stmt = statement.strip()
            if not stmt.upper().startswith("CREATE TABLE"):
                continue

            lines = stmt.splitlines()
            # Support quoted identifiers
            first_line = lines[0]
            if '"' in first_line:
                table_name = first_line.split('"')[1]
            else:
                table_name = first_line.split()[2]

            schema[table_name] = {
                "columns": {},
                "primary_keys": [],
                "foreign_keys": [],
                "unique_constraints": [],
            }

            for line in lines[1:]:
                line = line.strip().rstrip(",")
                if not line or line in (")",
                    ");",
                ):
                    continue
                upper_line = line.upper()

                if upper_line.startswith("PRIMARY KEY"):
                    pk_cols = (
                        line[line.find("(") + 1 : line.find(")")].replace('"', "").split(",")
                    )
                    schema[table_name]["primary_keys"].extend([c.strip() for c in pk_cols])
                    continue

                if upper_line.startswith("UNIQUE"):
                    uq_cols = (
                        line[line.find("(") + 1 : line.find(")")].replace('"', "").split(",")
                    )
                    schema[table_name]["unique_constraints"].extend([c.strip() for c in uq_cols])
                    continue

                if upper_line.startswith("FOREIGN KEY"):
                    fk_cols = (
                        line[line.find("(") + 1 : line.find(")")].replace('"', "").split(",")
                    )
                    schema[table_name]["foreign_keys"].extend([c.strip() for c in fk_cols])
                    continue

                parts = line.split()
                col_name = parts[0].replace('"', "")
                col_type = " ".join(
                    [p for p in parts[1:] if p.upper() not in ("PRIMARY", "UNIQUE", "REFERENCES", "CONSTRAINT", "DEFAULT", "NOT", "NULL")]
                )
                dtype_normalized = next(
                    (mask_db_types[tag] for tag in mask_db_types if tag in col_type.upper()),
                    col_type,
                )
                schema[table_name]["columns"][col_name] = dtype_normalized
        return schema

    def check_db_schema(self, debug: bool = False) -> bool:
        """Validate that the database schema matches init_db.sql (tables/columns/types)."""
        try:
            expected = self._get_expected_schema()
            current = self._get_current_schema()

            missing_tables: List[str] = []
            missing_columns: Dict[str, List[str]] = {}
            type_mismatches: Dict[str, Dict[str, Tuple[str, str]]] = {}

            for table in expected:
                if table not in current:
                    missing_tables.append(table)
                    continue

                expected_cols = expected[table]["columns"]
                current_cols = current[table]["columns"]

                diff_missing = set(expected_cols.keys()) - set(current_cols.keys())
                if diff_missing:
                    missing_columns[table] = sorted(list(diff_missing))

                for col, expected_type in expected_cols.items():
                    if col in current_cols:
                        current_type = current_cols[col]
                        if expected_type.lower() != current_type.lower():
                            type_mismatches.setdefault(table, {})[col] = (expected_type, current_type)

            all_good = not (missing_tables or missing_columns or type_mismatches)
            msg = (
                "✅ Database schema is fully synchronized with init_db.sql"
                if all_good
                else (
                    "⚠️ Schema differences:\n"
                    f"Missing Tables: {missing_tables}\n"
                    f"Missing Columns: {missing_columns}\n"
                    f"Type Mismatches: {type_mismatches}"
                )
            )
            (print if debug else self.logger.info)(msg)
            return all_good
        except Exception as e:
            msg = f"❌ Error validating schema: {str(e)}"
            (print if debug else self.logger.error)(msg, exc_info=not debug)
            return False

    def db_status(self, debug: bool = False) -> None:
        """Validates DB connection + schema, exits on failure."""
        connection_ok = self.check_db_connection(debug=debug)
        schema_ok = self.check_db_schema(debug=debug) if connection_ok else False

        if not connection_ok or not schema_ok:
            msg = "🚨 Fatal: Database is not ready. Stopping execution."
            (print if debug else self.logger.critical)(msg)
            sys.exit(1)

        msg = "✅ Database is ready and schema is valid."
        (print if debug else self.logger.info)(msg)

class DataBaseBuilder(EstablishConnection):
    """Create/drop/init tables and seed control tables."""

    def __init__(self) -> None:
        super().__init__()
        self.ls_tables = [
            "FeeAndExpenses_AUSFinancialYearEndFeeV2",
            "FeeAndExpenses_AUSPDSFeeV2",
            "FeeAndExpenses_AnnualReportFees",
            "FeeAndExpenses_AnnualReportFeesCategory",
            "FeeAndExpenses_ProspectusFee",
            "Fundamentals_APRAInvestmentStrategy_Allocations",
            "Fundamentals_APRAInvestmentStrategy_HedgeFunds",
            "Fundamentals_FundshareClass",
            "Fundamentals_PlatformBasicInfo",
            "Fundamentals_TargetStrategicAssetAllocation",
            "Fundamentals_TradingExchangeSetailsV2",
            "PortfolioBreakdown_APRASurveryedAssetAllocation",
            "PortfolioBreakdown_AUSSurveyedAssetAllocation",
            "PortfolioBreakdown_AssetAllocationAUS",
            "RiskAndMeasures_MPTStatistics",
            "RiskAndMeasures_RelativeRiskMeasures_BroadassetClass",
            "RiskAndMeasures_RiskMeasures",
            "RiskAndMeasures_RiskMeasuresCategory",
            "RiskAndMeasures_RiskMeasures_BroadassetClassCategory",
            "TrainingMonthEndPerformance_TrainingTotalReturns",
            "TrainingMonthEndPerformance_TrainingTotalReturnsCategory",
        ]

    def _drop_tables(self, tables_to_remove: List[str]) -> None:
        """Drop selected tables in 'public' schema."""
        if not tables_to_remove:
            self.logger.info("No tables to drop.")
            return
        try:
            with self._get_connection() as conn:
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        DO $$ DECLARE
                            r RECORD;
                        BEGIN
                            FOR r IN (
                                SELECT tablename
                                FROM pg_tables
                                WHERE schemaname = 'public'
                                AND tablename = ANY(%s)
                            ) LOOP
                                EXECUTE 'DROP TABLE IF EXISTS public.' || quote_ident(r.tablename) || ' CASCADE';
                            END LOOP;
                        END $$;
                        """,
                        (tables_to_remove,),
                    )
            self.logger.info(
                f"Database '{self.db_name}' successfully dropped {len(tables_to_remove)} table(s)."
            )
        except Exception as e:
            self.logger.error(f"Error dropping tables: {e}", exc_info=True)

    def _gen_init_tables(self) -> Tuple[List[str], pd.DataFrame, pd.DataFrame]:
        ls_apis = [
            "_".join(api.split("_")[:2]) if ("Allocations" in api or "HedgeFunds" in api) else api
            for api in self.ls_tables
        ]

        dfTables = pd.DataFrame({"table_name": self.ls_tables, "api_name": ls_apis})
        dfTables["num_records"] = 0
        dfTables["num_create"] = 0
        dfTables["num_update"] = 0
        dfTables["num_reopen"] = 0
        dfTables["num_close"] = 0
        dfTables["success"] = False  # (sic) kept to match existing schema
        now = datetime.now()
        user = os.getenv("ETL_USER")
        dfTables["create_user"] = user
        dfTables["create_datetime"] = now
        dfTables["update_datetime"] = now
        dfTables["reload_datetime"] = now
        dfTables["error_description"] = "Starting table"

        ls_apis_unique = sorted(list(set(ls_apis)))
        dfAPIs = pd.DataFrame({"api_name": ls_apis_unique})
        dfAPIs["success"] = False
        dfAPIs["is_active"] = True
        dfAPIs["create_user"] = user
        dfAPIs["create_datetime"] = now
        dfAPIs["update_datetime"] = now
        dfAPIs["reload_datetime"] = now
        dfAPIs["error_description"] = "Starting table"

        requirement_tables = ["APIs", "APIs_Tables"] + dfTables["table_name"].to_list()
        return requirement_tables, dfAPIs, dfTables

    def _list_tables_db(self) -> List[str]:
        tables: List[str] = []
        try:
            with self._get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_type = 'BASE TABLE'
                          AND table_schema NOT IN ('pg_catalog', 'information_schema');
                        """
                    )
                    tables = [row[0] for row in cursor.fetchall()]
        except Exception as e:
            self.logger.error(f"Error listing tables: {e}", exc_info=True)
        return tables

    def initialize_database(self, force: bool = True, debug: bool = False) -> None:
        """Create tables using the SQL schema file and seed control tables."""
        sql_path = self.init_sql_path
        if not os.path.exists(sql_path):
            self.logger.error("SQL schema file not found.")
            return

        requirement_tables, dfAPIs, dfTables = self._gen_init_tables()
        db_tables_list = self._list_tables_db()
        intersecting_tables = sorted(list(set(requirement_tables).intersection(db_tables_list)))

        if not force and intersecting_tables:
            self.logger.error(
                "Database contains tables that conflict with the required schema. Use --force to drop and reinitialize."
            )
            return

        if intersecting_tables:
            self._drop_tables(intersecting_tables)

        with open(sql_path, "r", encoding="utf-8") as f:
            sql_commands = f.read()

        # Execute statements one-by-one for compatibility
        statements = [s.strip() for s in sqlparse.split(sql_commands) if s.strip()]

        try:
            with self._get_engine().connect() as sa_conn:
                raw_connection = sa_conn.connection
                with raw_connection.cursor() as cursor:
                    for stmt in statements:
                        cursor.execute(stmt)
                raw_connection.commit()
            # Seed control tables
            self.append_table_from_dataframe(dfAPIs, "APIs")
            self.append_table_from_dataframe(dfTables, "APIs_Tables")
            msg = "✅ Database is created."
            if debug:
                print(msg)
            else:
                self.logger.info(msg)
        except Exception as e:
            msg = "🚨 Fatal: Database is not posible to create."
            if debug:
                print(msg)
            else:
                self.logger.critical(msg)
            raise
        


