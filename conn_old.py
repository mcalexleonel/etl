"""
Padua Solutions | Sydney, Australia
Morningstar ETL Pipeline
Version: 1.1 | Date: 5 June 2025
Author: Alex Martinez 
"""

import pandas as pd

from sqlalchemy import create_engine, text, MetaData
from sqlalchemy.dialects.postgresql import insert as pg_insert  # optional: PostgreSQL-specific
from sqlalchemy.exc import SQLAlchemyError

import psycopg2

import os

import logging


from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

env_type = os.getenv('ENV_TYPE', 'docker')

host_map = {
    'local': os.getenv('POSTGRES_HOST_LOCAL'),
    'docker': os.getenv('POSTGRES_HOST_DOCKER'),
    'linux': os.getenv('POSTGRES_HOST_LINUX')
}

# Access environment variables using os.environ
host_db = host_map.get(env_type)
db_name = os.getenv('POSTGRES_DATABASE')
user_db = os.getenv('POSTGRES_USER')
password_db = os.getenv('POSTGRES_PASSWORD')
port_db = os.getenv('POSTGRES_PORT')



##

class CheckConnection:
    """Handles email notifications for the ETL process"""
    
    def __init__(self):
        self.host_db = host_map.get(env_type)
        self.db_name = os.getenv('POSTGRES_DATABASE')
        self.user_db = os.getenv('POSTGRES_USER')
        self.password_db = os.getenv('POSTGRES_PASSWORD')
        self.port_db = os.getenv('POSTGRES_PORT')
        self.logger = logging.getLogger(__name__)
        
    def check_db_connection(self):
        """
        Check PostgreSQL connection availability.

        Returns:
            True if connection is successful, False otherwise.
        """
        try:
            conn = psycopg2.connect(
                host=self.host_db,
                dbname=self.db_name,
                user=self.user_db,
                password=self.password_db,
                port=self.port_db,
                connect_timeout=5
            )
            conn.close()
            self.logger.info(f"ETL Database connection successful. host:{host_db} | dbname:{db_name} | user:{user_db}")
            return True
        except psycopg2.OperationalError as e:
            self.logger.error(f"ETL Database connection failed: host:{host_db} | dbname:{db_name} | user:{user_db}")
            self.logger.error(f"ETL Database connection error: {str(e)}", exc_info=True)
            return False


def check_db_connection(print_msg=False):
    """
    Check PostgreSQL connection availability.

    Returns:
        True if connection is successful, False otherwise.
    """
    if print_msg:

        try:
            conn = psycopg2.connect(
                host=host_db,
                dbname=db_name,
                user=user_db,
                password=password_db,
                port=port_db,
                connect_timeout=5
            )
            conn.close()
            print(f"✅ Database connection successful. host:{host_db} | dbname:{db_name} | user:{user_db}")
            return True
        except psycopg2.OperationalError as e:
            print(f"❌ Database connection failed: host:{host_db} | dbname:{db_name} | user:{user_db} \n  -{e}")
            return False
    else:
        try:
            conn = psycopg2.connect(
                host=host_db,
                dbname=db_name,
                user=user_db,
                password=password_db,
                port=port_db,
                connect_timeout=5
            )
            conn.close()
            logger.info(f"ETL Database connection successful. host:{host_db} | dbname:{db_name} | user:{user_db}")
            return True
        except psycopg2.OperationalError as e:
            logger.error(f"ETL Database connection failed: host:{host_db} | dbname:{db_name} | user:{user_db}")
            logger.error(f"ETL Database connection error: {str(e)}", exc_info=False)
            return False


def get_engine(db = db_name):

    engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db}")

    return engine

def initialize_database_from_sql_file(sql_file_path, engine):
    """
    Execute a .sql file that contains multiple CREATE TABLE statements.
    This uses raw DBAPI cursor via SQLAlchemy engine.

    :param sql_file_path: Path to the .sql file
    :param engine: SQLAlchemy engine
    """
    with open(sql_file_path, 'r') as file:
        sql_commands = file.read()

    # Use raw DBAPI connection from SQLAlchemy engine
    with engine.connect() as conn:
        with conn.execution_options(isolation_level="AUTOCOMMIT"):
            raw_conn = conn.connection
            cursor = raw_conn.cursor()
            try:
                cursor.execute(sql_commands)
                print("Database tables created successfully.")
            except Exception as e:
                print("Database initialization failed:", e)
                raise
            finally:
                cursor.close()

def update_dataframe_to_postgres(db, dfUpdate, table, p=True):
    """
    Updates the 'Records' table in PostgreSQL with the provided DataFrame.
    
    Parameters:
    - dfUpdate: DataFrame containing updated records.
    - db_url: PostgreSQL connection string (e.g., 'postgresql://user:password@host:port/database')
    """
    
    # Create database connection

    num_rows = len(dfUpdate)

    if not dfUpdate.empty:

        engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db}")
        
        with engine.connect() as conn:
            for _, row in dfUpdate.iterrows():
                record_id = row["id"]

                # Check if the ID exists
                result = conn.execute(text(f"SELECT * FROM public.\"{table}\" WHERE id = :id"), {"id": record_id})
                existing_record = result.fetchone()

                if existing_record:
                    # Prepare the update statement dynamically
                    update_fields = []
                    params = {"id": record_id}

                    for col in dfUpdate.columns:
                        if col != "id":  # Skip the ID column
                            new_value = row[col]
                            update_fields.append(f'"{col}" = :{col}')
                            params[col] = new_value

                    if update_fields:
                        update_query = f"""
                        UPDATE public."{table}"
                        SET {', '.join(update_fields)}
                        WHERE id  = :id
                        """
                        conn.execute(text(update_query), params)

            conn.commit()

        num_rows = len(dfUpdate)
        
        if p:
            print(f"Update completed successfully. number of rows {num_rows}")
    
    return num_rows

def remove_dataframe_to_postgres(db, dfRemove, table, p=True):
    """
    Deletes records from the 'Records' table in PostgreSQL based on the given DataFrame.

    Parameters:
    - dfRemove: DataFrame containing records to be deleted.
    - db_url: PostgreSQL connection string (e.g., 'postgresql://user:password@host:port/database')
    """
    num_rows = len(dfRemove)

    if not dfRemove.empty:

        # Create database connection
        engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db}")

        with engine.connect() as conn:
            # Convert DataFrame 'id' column to a list of IDs to delete
            ids_to_delete = tuple(dfRemove["id"].tolist())

            if not ids_to_delete:
                if p:
                    print("No records to delete.")
                return num_rows

            # Execute delete statement (Cascades to related tables)
            delete_query = text(f"""
                DELETE FROM public."{table}"
                WHERE id IN :ids
            """)

            conn.execute(delete_query, {"ids": ids_to_delete})
            conn.commit()

        if p:
            print(f"Deleted {num_rows} records successfully.")


    return num_rows
    
def append_dataframe_to_postgres(db, df, table_name, p=True):
    """
    Load a DataFrame into the specified PostgreSQL table in Docker.

    Parameters:
    - df (pd.DataFrame): The DataFrame to load.
    - table_name (str): The name of the target table in the PostgreSQL database.
    """

    if not df.empty:

        try:
            # Create the connection string
            engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db}")

            # Load the DataFrame into PostgreSQL
            df.to_sql(table_name, engine, if_exists="append", index=False)

            

            if p:
                print(f"Data appended successfully into table '{table_name}'.")
                
            
        except Exception as e:

            print("An error occurred: append_dataframe_to_postgres", e)
    
###

def query_table_to_dataframe(db, query, p=True):
    """
    Executes a SQL query on a PostgreSQL database and returns the result as a pandas DataFrame.
    
    Parameters:
        query (str): The SQL query to execute.
        
    Returns:
        pd.DataFrame: DataFrame containing the query results.
    """
    engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db}")
    
    try:
        # Execute the query and load data into a DataFrame
        df = pd.read_sql(query, engine)
        if p:
            print("Data loaded successfully.")
        return df
    except Exception as e:
        print("An error occurred: query_table_to_dataframe", e)
        return None
    finally:
        engine.dispose()  # Close the connection after use

###

def update_table_from_dataframe(df: pd.DataFrame, table_name: str, db_name: str = 'postgress'):
    """
    Updates a PostgreSQL table using a DataFrame.
    Dynamically adapts to DataFrame columns (must include 'id').

    Parameters:
        df (pd.DataFrame): DataFrame containing columns to update, must include 'id'.
        table_name (str): Name of the target table.
        user_db (str): Database username.
        password_db (str): Database password.
        host (str): Host address of the DB.
        port_db (int): Port number of the DB.
        db_name (str): Name of the database (default: 'postgress').
    """

    if 'id' not in df.columns:
        raise ValueError("DataFrame must include an 'id' column for matching records.")

    # Prepare dynamic column list (excluding id for SET clause)
    update_columns = [col for col in df.columns if col != 'id']

    if not update_columns:
        raise ValueError("No columns to update (only 'id' found).")

    # SQL-friendly column list for the subquery
    all_columns = ['id'] + update_columns

    # Build connection
    connection_string = f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db_name}"
    engine = create_engine(connection_string)

    # Create SQL-safe VALUES list using mogrify
    conn = engine.raw_connection()
    cursor = conn.cursor()
    values_str = ",\n        ".join(
        cursor.mogrify(f"({', '.join(['%s'] * len(all_columns))})", tuple(row)).decode("utf-8")
        for row in df[all_columns].itertuples(index=False, name=None)
    )
    cursor.close()
    conn.close()

    # Build SET clause dynamically
    set_clause = ",\n    ".join(
        f"{col} = source.{col}" for col in update_columns
    )

    # Final SQL
    update_sql = f"""
    UPDATE public."{table_name}" AS target
    SET
        {set_clause}
    FROM (
        VALUES
        {values_str}
    ) AS source ({', '.join(all_columns)})
    WHERE target.id = source.id;
    """

    # Execute
    with engine.begin() as connection:
        connection.execute(text(update_sql))

def append_table_from_dataframe(df: pd.DataFrame, table_name: str, db_name: str = 'postgress'):
    """
    Load a DataFrame into the specified PostgreSQL table in Docker.

    Parameters:
    - df (pd.DataFrame): The DataFrame to load.
    - table_name (str): The name of the target table in the PostgreSQL database.
    """

    if not df.empty:

        try:
            # Create the connection string
            engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db_name}")

            # Load the DataFrame into PostgreSQL
            df.to_sql(table_name, engine, if_exists="append", index=False)
            
        except Exception as e:

            print("An error occurred: append_table_from_dataframe", e)
  
###

def insert_or_update_records(db, df, table_name, key_columns, schema=None):
    """
    Insert or update records from a dataframe into a PostgreSQL table.

    :param db: Database name
    :param df: pandas DataFrame with data to insert/update
    :param table_name: Target table name
    :param key_columns: List of columns used as unique constraint or primary key
    :param schema: Schema name (optional)
    """
    # Create SQLAlchemy engine
    engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db}")

    # Reflect table metadata
    metadata = MetaData()
    metadata.reflect(bind=engine, schema=schema)
    table_key = f"{schema}.{table_name}" if schema else table_name
    table = metadata.tables.get(table_key)

    if table is None:
        raise ValueError(f"Table '{table_key}' not found in the database.")

    with engine.begin() as conn:
        for _, row in df.iterrows():
            row_dict = row.to_dict()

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



def insert_or_update_records_dict(db, data, table_name, key_columns, schema=None):
    """
    Insert or update records from a dataframe into a PostgreSQL table.

    :param db: Database name
    :param df: pandas DataFrame with data to insert/update
    :param table_name: Target table name
    :param key_columns: List of columns used as unique constraint or primary key
    :param schema: Schema name (optional)
    """
    # Create SQLAlchemy engine
    engine = create_engine(f"postgresql+psycopg2://{user_db}:{password_db}@{host_db}:{port_db}/{db}")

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


###

def alter_column_to_decimal(db, table_name, column_name, precision=10, scale=6):
    try:
        # Connect to the PostgreSQL database
        conn = psycopg2.connect( host=host_db,database=db, user=user_db, password=password_db, port=port_db)
        conn.autocommit = True
        cur = conn.cursor()

        # Prepare and execute ALTER TABLE command
        alter_query = f"""
        ALTER TABLE "{table_name}"
        ALTER COLUMN {column_name} TYPE DECIMAL({precision},{scale})
        USING {column_name}::DECIMAL({precision},{scale});
        """
        cur.execute(alter_query)
        print(f"Column '{column_name}' in table '{table_name}' successfully altered to DECIMAL({precision},{scale}).")

        cur.close()
        conn.close()

    except Exception as e:
        print("Error altering column:", e)

def alter_column_to_varchar(db, table_name, column_name, max_d=25):
    try:
        # Connect to the PostgreSQL database
        conn = psycopg2.connect( host=host_db,database=db, user=user_db, password=password_db, port=port_db)
        conn.autocommit = True
        cur = conn.cursor()

        # Prepare and execute ALTER TABLE command
        alter_query = f"""
        ALTER TABLE "{table_name}"
        ALTER COLUMN {column_name} TYPE VARCHAR({max_d})
        USING {column_name}::VARCHAR({max_d});
        """
        cur.execute(alter_query)
        print(f"Column '{column_name}' in table '{table_name}' successfully altered to VARCHAR({max_d}).")

        cur.close()
        conn.close()

    except Exception as e:
        print("Error altering column:", e)



def list_databases(p=False):

    ls_db = []

    cursor = None
    conn = None
    
    try:       
        # Connect to the default 'postgres' database
        conn = psycopg2.connect(host=host_db,user=user_db,password=password_db,port=port_db,dbname='postgres')
        conn.autocommit = True  # Required to list databases
        cursor = conn.cursor()

        # Fetch all databases
        cursor.execute("SELECT datname FROM pg_database WHERE datistemplate = false;")
        databases = cursor.fetchall()

        srting_ = "Available Databases: \n"
        
        for db in databases:
            srting_ = srting_ + f" - {db[0]} \n"
            ls_db.append(db[0])

        if p:
            print(srting_)

    except Exception as e:
        print("Error connecting to PostgreSQL:", e)
        
    finally:
        cursor.close()
        conn.close()
    return ls_db

def list_tables_db(db = db_name):

    # print(f'base de datos: {db}')

    cursor = None
    conn = None
    
    try:

        conn = psycopg2.connect( host=host_db,database=db, user=user_db, password=password_db, port=port_db)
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

def inspect_database(db = db_name):

    def convert_foreign_keys(fk_list):
        fk_dict = {}

        for ref_col, schema, table, foreign_col in fk_list:
            if table not in fk_dict:
                fk_dict[table] = {
                    'referent_columns': [],
                    'foreign_columns': []
                }
            # Avoid duplicates
            if ref_col not in fk_dict[table]['referent_columns']:
                fk_dict[table]['referent_columns'].append(ref_col)
            if foreign_col not in fk_dict[table]['foreign_columns']:
                fk_dict[table]['foreign_columns'].append(foreign_col)

        return fk_dict

    schema='public'

    cursor = None
    conn = None
    
    try:
        conn = psycopg2.connect( host=host_db,database=db, user=user_db, password=password_db, port=port_db)
        cursor = conn.cursor()

        # Query for tables
        cursor.execute("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE' AND table_schema NOT IN ('pg_catalog', 'information_schema');
        """)
        tables = cursor.fetchall()

        data = []
        data_foreign = []

        for schema, table in tables:
            # Unique columns
            cursor.execute("""
                SELECT kcu.column_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                WHERE tc.constraint_type = 'UNIQUE'
                  AND tc.table_name = %s
                  AND tc.table_schema = %s;
            """, (table, schema))
            unique_columns = [row[0] for row in cursor.fetchall()]

            # Foreign key relations
            cursor.execute("""
                SELECT
                    kcu.column_name,
                    ccu.table_schema AS foreign_table_schema,
                    ccu.table_name AS foreign_table_name,
                    ccu.column_name AS foreign_column_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_name = kcu.constraint_name
                JOIN information_schema.constraint_column_usage ccu
                  ON ccu.constraint_name = tc.constraint_name
                WHERE tc.constraint_type = 'FOREIGN KEY'
                  AND tc.table_name = %s
                  AND tc.table_schema = %s;
            """, (table, schema))

            foreign_keys = cursor.fetchall()
            fk_relations = [f"{row[0]} ➝ {row[1]}.{row[2]}.{row[3]}" for row in foreign_keys]

            diforeign_keys = convert_foreign_keys(foreign_keys)

            foreign_temp = [[table] + [row[0] ,row[2],row[3]] for row in foreign_keys]

            di_row ={
                'db_name': db,
                'table_name': table,
                'unique_columns': ', '.join(unique_columns),
                'foreign_key_relations': '\n'.join(fk_relations) if fk_relations else None,
                'foreign_dict': diforeign_keys if diforeign_keys else None
            }

            data.append(di_row)
            if foreign_temp:
                data_foreign.append(foreign_temp)

        df = pd.DataFrame(data)
        dfForeign = pd.DataFrame(data_foreign, columns = ['table_name', 'referent_column','foreign_table', 'foreign_column'])
        

    except Exception as e:
        print("Error:", e)
        df = pd.DataFrame()
        dfForeign = pd.DataFrame()

    finally:
        cursor.close()
        conn.close()

    return df, dfForeign

def inspect_dbname_table_info(table_name, db = db_name ):

    schema='public'

    try:
        conn = psycopg2.connect( host=host_db, database=db, user=user_db, password=password_db, port=port_db)
        cursor = conn.cursor()

        # Get column names, data types, character max length
        cursor.execute(f"""
            SELECT 
                column_name, 
                data_type, 
                character_maximum_length
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s;
        """, (schema, table_name))
        columns_info = cursor.fetchall()

        # Get unique columns (includes PK and UNIQUE constraints)
        cursor.execute(f"""
            SELECT 
                kcu.column_name
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema = kcu.table_schema
            WHERE tc.constraint_type IN ('UNIQUE', 'PRIMARY KEY')
              AND tc.table_name = %s
              AND tc.table_schema = %s;
        """, (table_name, schema))
        unique_columns = {row[0] for row in cursor.fetchall()}

        cursor.close()
        conn.close()

        # Build DataFrame
        df = pd.DataFrame(columns_info, columns=['column_name', 'data_type', 'varchar_len'])
        df['is_unique'] = df['column_name'].apply(lambda col: col in unique_columns)

        return df

    except Exception as e:
        print("Error retrieving schema info:", e)
        return pd.DataFrame()

###  drop

def drop_existing_required_tables(engine, required_tables):
    """Drop tables from the database that match the required table names"""
    from sqlalchemy import text

    with engine.connect() as conn:
        for table in required_tables:
            try:
                conn.execute(text(f'DROP TABLE IF EXISTS public."{table}" CASCADE;'))
                return f"Table '{table}' dropped successfully."
            except Exception as e:
                return f"Failed to drop table '{table}': {str(e)}"

import logging
logger = logging.getLogger(__name__)

def DropTables_DB(ls_tables, db=db_name):
    """
    Drop all tables in the 'public' schema of the given database,
    except those listed in ls_tables.
    """
    import psycopg2  # asegúrate que esté disponible
    cur = None
    conn = None

    try:
        conn = psycopg2.connect(
            host=host_db,
            database=db,
            user=user_db,
            password=password_db,
            port=port_db
        )
        conn.autocommit = True
        cur = conn.cursor()

        table_condition = ""
        if ls_tables:
            table_condition = "AND tablename IN ({})".format(
                ", ".join(["'%s'" % table for table in ls_tables])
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
        logger.info(f"Database '{db}' successfully dropped {len(ls_tables)} table(s).")

    except Exception as e:
        logger.error(f"Error dropping tables: {e}", exc_info=True)

    finally:
        if cur:
            cur.close()
        if conn:
            conn.close()



## create Table for postgress

def BuildtableFromDataFrame(df, table_name='table_name', primary_key_ls =[] ):

    def Create_Row_Variable(col):
    
        string = ''
        if col[1]=='object':
            if col[0]<25:
                string = f'   {col[2]} VARCHAR(25),'
            elif col[0]<50:
                string = f'   {col[2]} VARCHAR(50),'
            elif col[0]<100:
                string = f'   {col[2]} VARCHAR(100),'
            elif col[0]<200:
                string = f'   {col[2]} VARCHAR(200),'
            elif col[0]>=200:
                string = f'   {col[2]} TEXT,'
        elif 'int' in col[1]:
            string = f'   {col[2]} INT,' 
        elif 'float' in col[1]:
            string = f'   {col[2]} DECIMAL(16,6),' 
        elif 'bool' in col[1]:
            string = f'   {col[2]} BOOLEAN,' 
        elif 'date' in col[1]:
            string = f'   {col[2]} TIMESTAMP,' 
        else:
            print(f'the column need to be set{col}')

        return string

    start_string = f'CREATE TABLE public."{table_name}" ( \n'

    string_list = []

    if len(primary_key_ls)>0:
        string = f'   id SERIAL PRIMARY KEY, ' 
        string_list.append(string)

        ls_rows = [[int(max(df[col].map(str).apply(len))*1.4) ,str(df[col].dtype),col ] for col in primary_key_ls ]
        for row in ls_rows:
            string = Create_Row_Variable(row)
            string_list.append(string)

    else:

        string = f'   id INT PRIMARY KEY, ' 
        string_list.append(string)

    ls_cols = [[int(max(df[cols].map(str).apply(len))*1.4) ,str(df[cols].dtype),cols ] for cols in df if cols not in primary_key_ls]
    for col in ls_cols:
        string = Create_Row_Variable(col)
        string_list.append(string)

    body_string = '\n'.join(string_list)

    if len(primary_key_ls)>0:
        final_string = f"\nUNIQUE ({', '.join(primary_key_ls)})\n);"
        # 'FOREIGN KEY (account_number, platform_id) REFERENCES public."Records"(account_number, platform_id)'
    else:
        body_string = body_string[:-1]
        final_string = '\n);'

    string_return = start_string + body_string + final_string

    return string_return


def BuildtableFromDataFrame(df, table_name='table_name', primary_key_ls =[] ):

    def Create_Row_Variable(col):
    
        string = ''
        if col[1]=='object':
            if col[0]<25:
                string = f'   {col[2]} VARCHAR(25),'
            elif col[0]<50:
                string = f'   {col[2]} VARCHAR(50),'
            elif col[0]<100:
                string = f'   {col[2]} VARCHAR(100),'
            elif col[0]<200:
                string = f'   {col[2]} VARCHAR(200),'
            elif col[0]>=200:
                string = f'   {col[2]} TEXT,'
        elif 'int' in col[1]:
            string = f'   {col[2]} INT,' 
        elif 'float' in col[1]:
            string = f'   {col[2]} DECIMAL(16,6),' 
        elif 'bool' in col[1]:
            string = f'   {col[2]} BOOLEAN,' 
        elif 'date' in col[1]:
            string = f'   {col[2]} TIMESTAMP,' 
        else:
            print(f'the column need to be set{col}')

        return string

    start_string = f'CREATE TABLE public."{table_name}" ( \n'

    string_list = []

    if len(primary_key_ls)>0:
        string = f'   id SERIAL PRIMARY KEY, ' 
        string_list.append(string)

        ls_rows = [[int(max(df[col].map(str).apply(len))*1.4) ,str(df[col].dtype),col ] for col in primary_key_ls ]
        for row in ls_rows:
            string = Create_Row_Variable(row)
            string_list.append(string)

    else:

        string = f'   id INT PRIMARY KEY, ' 
        string_list.append(string)

    ls_cols = [[int(max(df[cols].map(str).apply(len))*1.4) ,str(df[cols].dtype),cols ] for cols in df if cols not in primary_key_ls]
    for col in ls_cols:
        string = Create_Row_Variable(col)
        string_list.append(string)

    body_string = '\n'.join(string_list)

    if len(primary_key_ls)>0:
        final_string = f"\nUNIQUE ({', '.join(primary_key_ls)})\n);"
        # 'FOREIGN KEY (account_number, platform_id) REFERENCES public."Records"(account_number, platform_id)'
    else:
        body_string = body_string[:-1]
        final_string = '\n);'

    string_return = start_string + body_string + final_string

    return string_return



### DB_Diagram


def get_table_rows(table):
    query = Query_RowCount(table)

    df = run_mysql_query(query)
    
    return df

def get_table(table, LIMIT = None):

    if LIMIT:
        query = f"SELECT * FROM production_romaonline.{table} LIMIT {LIMIT}"
    else:
        query = f"SELECT * FROM production_romaonline.{table}"
    print(query)

    return run_mysql_query(query)

def CreateTable_DB_Diagram(table, primary_key = 'id'):
    
    dfTableInfo = inspect_dbname_table_info(table)

    ls = [f"TABLE {table} {'{'}"]
    for index in dfTableInfo.index:
        column_name = dfTableInfo['column_name'][index]
        type_ = dfTableInfo['data_type'][index]
        if type_ in ['int','tinyint','integer']:
            type_val = 'integer'
        elif ('datetime' in type_) | ('timestamp' in type_):
            type_val = 'timestamp'
        elif type_  in ['decimal', 'numeric']:
            type_val = 'float'
        else:
            type_val = 'varchar'
        if column_name == primary_key:
            ls.append(f"  {column_name} {type_val} [primary key]")
        else:
            ls.append(f"  {column_name} {type_val}")
    ls = ls + ['}']
    
    return '\n'.join(ls)

def CreateDiagram(db = db_name, file_name='table_name'):

    dfTables, dfForeign = inspect_database(db)
    ls_tables = dfTables['table_name'].to_list()

    ls_diagrams = []
    for table in ls_tables:
        db_Diagram = CreateTable_DB_Diagram(table)
        ls_diagrams.append(db_Diagram)


    ls_ref = []
    
    for index in dfForeign.index:
        table_name = ls_tables['table_name'][index]
        referent_column = ls_tables['referent_column'][index]
        foreign_table = ls_tables['foreign_table'][index]
        foreign_column = ls_tables['foreign_column'][index]

        ls_ref.append( f'Ref: {table_name}.{referent_column} <> {foreign_table}.{foreign_column}')

    with open(file_name, 'w') as f:
        f.write('\n\n'.join(ls_diagrams)+'\n\n'+'\n'.join(ls_ref))
    
    num_tables = str(len(ls_tables))
    num_ref = str(len(ls_ref))
    
    print(f"schema create '{file_name}' == Number of tables {num_tables} == number of references {num_ref}" )

    return ls_novisible

def CreateSectionDiagram(ls_look, db = db_name, file_name='table_name'):

    dfTables = inspect_database(db)
    ls_all_tables = dfTables['table_name'].to_list()

    dfID = search_column_in_tables('ID')
    dfID = dfID[dfID['column_name']!='ID'].reset_index(drop=True)


    ls_related_tables = []
    for table in ls_look:
        query = Query_ExploreTable2(table)
        dftemp = run_mysql_query(query)
        dftemp.drop_duplicates(inplace=True)
        dftemp = dftemp.reset_index(drop=True)
        temp_ls = [subtable[:-2] for subtable in dftemp['column_name'] if (len(subtable)>2) and (subtable[-2:]=='ID') and (subtable[-2:] in ls_all_tables) ]

        ls_related_tables = ls_related_tables + temp_ls

        dftemp = dfID[dfID['column_name']==table+'ID'].reset_index(drop=True)
        ls_related_tables = ls_related_tables + dftemp['table_name'].to_list()

    # for table in ls_related_tables if table in 
    ls_tables = ls_look + ls_related_tables

    ls_diagrams = []

    for table in ls_tables:
        db_Diagram = CreateTable_DB_Diagram(table)
        ls_diagrams.append(db_Diagram)

    dfID = dfID[dfID['table_name'].isin(ls_tables)].reset_index(drop=True)

    ls_ref = []
    ls_novisible = []
    for index in dfID.index:
        table_name = dfID['table_name'][index]
        column_name = dfID['column_name'][index]
        ref_table = column_name.replace('ID','')
        if ref_table in ls_tables:
            ls_ref.append( f'Ref: {table_name}.{column_name} <> {ref_table}.ID')
        else:
            ls_novisible.append(ref_table)

    with open(file_name, 'w') as f:
        f.write('\n\n'.join(ls_diagrams)+'\n\n'+'\n'.join(ls_ref))

    num_tables = str(len(ls_tables))
    num_ref = str(len(ls_ref))

    print(f"schema create '{file_name}' == Number of tables {num_tables} == number of references {num_ref}" )

    return ls_novisible

###
