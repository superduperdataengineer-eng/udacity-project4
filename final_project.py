from datetime import timedelta
import pendulum

from airflow.decorators import dag
from airflow.operators.dummy import DummyOperator

from operators.final_project_operators.stage_redshift import StageToRedshiftOperator
from operators.final_project_operators.load_fact import LoadFactOperator
from operators.final_project_operators.load_dimension import LoadDimensionOperator
from operators.final_project_operators.data_quality import DataQualityOperator
from udacity.common import final_project_sql_statements


default_args = {
    'owner': 'udacity',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'email_on_retry': False,
    'start_date': pendulum.datetime(2025, 1, 1, tz="UTC")
}


@dag(
    default_args=default_args,
    description='Load and transform data in Redshift with Airflow',
    schedule_interval='0 * * * *',
    catchup=False,
    tags=['final_project']
)
def final_project():

    start_operator = DummyOperator(task_id='Begin_execution')
    end_operator = DummyOperator(task_id='End_execution')

    stage_events_to_redshift = StageToRedshiftOperator(
        task_id='Stage_events',
        table='staging_events',
        s3_path='s3://udacity-dend/log_data',
        json_path='s3://udacity-dend/log_json_path.json'
    )

    stage_songs_to_redshift = StageToRedshiftOperator(
        task_id='Stage_songs',
        table='staging_songs',
        s3_path='s3://udacity-dend/song_data',
        json_path='auto'
    )

    load_songplays_table = LoadFactOperator(
        task_id='Load_songplays_fact_table',
        table='songplays',
        sql_query=final_project_sql_statements.SONGPLAYS_TABLE_INSERT
    )

    load_user_dimension_table = LoadDimensionOperator(
        task_id='Load_user_dim_table',
        table='users',
        sql_query=final_project_sql_statements.USER_TABLE_INSERT,
        mode='truncate'
    )

    load_song_dimension_table = LoadDimensionOperator(
        task_id='Load_song_dim_table',
        table='songs',
        sql_query=final_project_sql_statements.SONG_TABLE_INSERT,
        mode='truncate'
    )

    load_artist_dimension_table = LoadDimensionOperator(
        task_id='Load_artist_dim_table',
        table='artists',
        sql_query=final_project_sql_statements.ARTIST_TABLE_INSERT,
        mode='truncate'
    )

    load_time_dimension_table = LoadDimensionOperator(
        task_id='Load_time_dim_table',
        table='time',
        sql_query=final_project_sql_statements.TIME_TABLE_INSERT,
        mode='truncate'
    )

    run_quality_checks = DataQualityOperator(
        task_id='Run_data_quality_checks',
        checks=[
            {
                'sql': "SELECT COUNT(*) FROM users WHERE userid IS NULL",
                'expected_result': 0
            }
        ]
    )

    start_operator >> [stage_events_to_redshift, stage_songs_to_redshift]
    [stage_events_to_redshift, stage_songs_to_redshift] >> load_songplays_table
    load_songplays_table >> [
        load_user_dimension_table,
        load_song_dimension_table,
        load_artist_dimension_table,
        load_time_dimension_table
    ]
    [
        load_user_dimension_table,
        load_song_dimension_table,
        load_artist_dimension_table,
        load_time_dimension_table
    ] >> run_quality_checks
    run_quality_checks >> end_operator


final_project_dag = final_project()
