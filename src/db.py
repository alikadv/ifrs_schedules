
import os
import src.const as cnst
import contextlib
from typing import Optional, Tuple, Any

import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
import psycopg2.extras

class PostgresClient:
    """
    Lightweight helper for running read-only SQL against a PostgreSQL 12
    instance and returning the results as a pandas DataFrame.

    Works with Python 3.6, pandas 1.1.*, and psycopg2-binary 2.9.*.
    """

    def __init__(
        self,
        host: str,
        database: str,
        user: str,
        password: str,
        port: int = 5432,
        connect_timeout: int = 10,
    ) -> None:
        self.dsn = (
            f"host={host} dbname={database} user={user} "
            f"password={password} port={port} connect_timeout={connect_timeout}"
        )

    @contextlib.contextmanager
    def _get_connection(self):
        conn = psycopg2.connect(self.dsn, cursor_factory=RealDictCursor)
        try:
            yield conn
        finally:
            conn.close()

    def run_query(
        self,
        query: str,
        params: Optional[Tuple[Any, ...]] = None,
        chunksize: Optional[int] = 1000,
    ) -> pd.DataFrame:
        """
        Execute *query* and return a DataFrame.

        Parameters
        ----------
        query : str
            The SQL statement to execute.
        params : tuple or None
            Values to safely interpolate into the SQL (use %(name)s or %s placeholders).
        chunksize : int or None
            If set, the query will be streamed in *chunksize* rows at a time
            and concatenated before returning—handy for large result sets.

        Returns
        -------
        pandas.DataFrame
        """
        with self._get_connection() as conn:
            if chunksize:
                chunks = pd.read_sql_query(query, conn, params=params, chunksize=chunksize)
                non_empty_chunks = [chunk for chunk in chunks if not chunk.empty]
                if non_empty_chunks:
                    return pd.concat(non_empty_chunks, ignore_index=True)
        raise ValueError("Query returned no results.")


    def insert_dataframe(self, df: pd.DataFrame, table_name: str):
        """
        Drop table if exists, create table based on DataFrame columns and types, then insert data.
        """
        if df.empty:
            raise ValueError("DataFrame is empty.")

        # Map pandas dtypes to PostgreSQL types
        dtype_mapping = {
            'int64': 'BIGINT',
            'float64': 'DOUBLE PRECISION',
            'object': 'TEXT',
            'bool': 'BOOLEAN',
            'datetime64[ns]': 'TIMESTAMP',
            'timedelta[ns]': 'INTERVAL'
        }

        columns_with_types = []
        for col, dtype in df.dtypes.items():
            pg_type = dtype_mapping.get(str(dtype), 'TEXT')
            columns_with_types.append(f'"{col}" {pg_type}')
        columns_sql = ', '.join(columns_with_types)

        drop_sql = f'DROP TABLE IF EXISTS "{table_name}";'
        create_sql = f'CREATE TABLE "{table_name}" ({columns_sql});'

        with self._get_connection() as conn:
            with conn.cursor() as cur:
                # Drop and create table
                cur.execute(drop_sql)
                cur.execute(create_sql)
                # Insert data
                columns = ','.join(f'"{col}"' for col in df.columns)
                values = [tuple(x) for x in df.to_numpy()]
                insert_query = f'INSERT INTO "{table_name}" ({columns}) VALUES %s'
                psycopg2.extras.execute_values(cur, insert_query, values)
            conn.commit()


