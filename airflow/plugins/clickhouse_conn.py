from airflow.models import Connection
from airflow import settings
import os
import logging

def create_or_update_clickhouse_connection():
    conn_id = 'clickhouse_default'
    
    # Read from environment variables matching .env names
    host = os.environ.get('CLICKHOUSE_HOST', 'clickhouse')
    port = int(os.environ.get('CLICKHOUSE_PORT', 8123))
    login = os.environ.get('CLICKHOUSE_USER', 'admin')
    password = os.environ.get('CLICKHOUSE_PASSWORD', 'soap_lake_admin')
    schema = os.environ.get('CLICKHOUSE_DB', 'soap_lake')
    
    session = settings.Session()
    conn = session.query(Connection).filter(Connection.conn_id == conn_id).first()
    
    if not conn:
        logging.info(f"Creating new Airflow connection '{conn_id}'")
        new_conn = Connection(
            conn_id=conn_id,
            conn_type='clickhouse',
            host=host,
            login=login,
            password=password,
            port=port,
            schema=schema
        )
        session.add(new_conn)
    else:
        # Update connection if parameters have changed
        changed = False
        if conn.host != host: conn.host = host; changed = True
        if conn.port != port: conn.port = port; changed = True
        if conn.login != login: conn.login = login; changed = True
        if conn.password != password: conn.password = password; changed = True
        if conn.schema != schema: conn.schema = schema; changed = True
        
        if changed:
            logging.info(f"Updating existing Airflow connection '{conn_id}' with new parameters")
    
    session.commit()
    session.close()

create_or_update_clickhouse_connection()
