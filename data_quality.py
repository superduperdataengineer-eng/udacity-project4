from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class DataQualityOperator(BaseOperator):
    ui_color = '#89DA59'

    @apply_defaults
    def __init__(
        self,
        redshift_conn_id='redshift',
        checks=None,
        *args, **kwargs
    ):
        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.checks = checks or []

    def execute(self, context):
        if not self.checks:
            raise ValueError("No data quality checks provided")

        self.log.info("Starting data quality checks")
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        for check in self.checks:
            sql = check.get('sql')
            expected_result = check.get('expected_result')

            if not sql or expected_result is None:
                raise ValueError(f"Invalid check configuration: {check}")

            self.log.info(f"Running check: {sql}")
            records = redshift.get_records(sql)

            if not records or not records[0]:
                raise ValueError(f"Data quality check failed. No results returned for SQL: {sql}")

            actual_result = records[0][0]

            if actual_result != expected_result:
                raise ValueError(
                    f"Data quality check failed.\n"
                    f"SQL: {sql}\n"
                    f"Expected: {expected_result}\n"
                    f"Got: {actual_result}"
                )

            self.log.info(f"Check passed. SQL: {sql}, Result: {actual_result}")

        self.log.info("All data quality checks passed successfully")
