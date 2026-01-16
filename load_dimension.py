from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class LoadDimensionOperator(BaseOperator):
    ui_color = '#80BD9E'

    @apply_defaults
    def __init__(
        self,
        redshift_conn_id='redshift',
        table='',
        sql_query='',
        mode='append',
        *args, **kwargs
    ):
        super(LoadDimensionOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql_query = sql_query
        self.mode = mode.lower()

    def execute(self, context):
        if not self.table:
            raise ValueError("table must be provided")

        if not self.sql_query:
            raise ValueError("sql_query must be provided")

        if self.mode not in ['append', 'truncate']:
            raise ValueError("mode must be 'append' or 'truncate'")

        self.log.info(f"Loading data into dimension table {self.table}")
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        if self.mode == 'truncate':
            self.log.info(f"Truncating table {self.table} before insert")
            redshift.run(f"TRUNCATE TABLE {self.table}", autocommit=True)

        self.log.info(f"Running SQL query:\n{self.sql_query}")
        redshift.run(self.sql_query, autocommit=True)

        self.log.info(f"Dimension table {self.table} loaded successfully")
