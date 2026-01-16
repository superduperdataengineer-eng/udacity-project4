
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class LoadFactOperator(BaseOperator):
    ui_color = '#F98866'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id='redshift',
                 table='',
                 sql_query='',
                 *args, **kwargs):
        """
        LoadFactOperator: Inserts data into a Redshift fact table.
        :param redshift_conn_id: Airflow connection ID for Redshift
        :param table: Target fact table
        :param sql_query: SQL query to insert data
        """
        super(LoadFactOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql_query = sql_query

    def execute(self, context):
        self.log.info(f"Loading data into fact table {self.table}")
        
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        # Optionally, you can truncate table first if needed
        # self.log.info(f"Truncating table {self.table}")
        # redshift.run(f"TRUNCATE TABLE {self.table}")

        self.log.info(f"Running SQL query:\n{self.sql_query}")
        redshift.run(self.sql_query)
        self.log.info(f"Fact table {self.table} loaded successfully")
