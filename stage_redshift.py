from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class StageToRedshiftOperator(BaseOperator):
    ui_color = '#358140'

    @apply_defaults
    def __init__(
        self,
        redshift_conn_id='redshift',
        table='',
        s3_path='',
        json_path='auto',
        region='us-east-1',
        *args, **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.s3_path = s3_path
        self.json_path = json_path
        self.region = region

    def execute(self, context):
        if not self.table or not self.s3_path:
            raise ValueError("table and s3_path must be provided")

        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        self.log.info(f"Truncating staging table {self.table}")
        redshift.run(f"TRUNCATE TABLE {self.table}", autocommit=True)

        copy_sql = f"""
            COPY {self.table}
            FROM '{self.s3_path}'
            IAM_ROLE '{{{{ var.value.redshift_iam_role }}}}'
            JSON '{self.json_path}'
            REGION '{self.region}';
        """

        self.log.info(f"Running COPY command:\n{copy_sql}")
        redshift.run(copy_sql, autocommit=True)
