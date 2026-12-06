import pyspark.sql.functions as F

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from config import (
    APP_NAME,
    CHECKPOINT_LOCATION,
    FEEDBACK_COLUMNS,
    INCOMING_MESSAGE_SCHEMA,
    KAFKA_SETTINGS,
    POSTGRES_LOCAL_SETTINGS,
    POSTGRES_REMOTE_SETTINGS,
    SPARK_JARS_PACKAGES,
)



# --- Функции чтения ---

def create_spark_session(app_name: str, spark_jars_packages: str) -> SparkSession:
    """Создаёт Spark-сессию с пакетами для Kafka и PostgreSQL."""
    return (SparkSession.builder
            .appName(app_name)
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.jars.packages', spark_jars_packages)
            .getOrCreate())


def build_kafka_options(kafka_settings: dict) -> dict:
    """Собирает общие опции подключения к Kafka (используются и для чтения, и для записи)."""
    jaas_config = ('org.apache.kafka.common.security.scram.ScramLoginModule required '
                   f'username="{kafka_settings["user"]}" '
                   f'password="{kafka_settings["password"]}";')
    return {
        'kafka.bootstrap.servers': kafka_settings['bootstrap_servers'],
        'kafka.security.protocol': 'SASL_SSL',
        'kafka.sasl.mechanism': 'SCRAM-SHA-512',
        'kafka.sasl.jaas.config': jaas_config,
    }


def read_kafka_stream(spark: SparkSession, kafka_settings: dict, topic: str) -> DataFrame:
    """Читает поток сообщений из топика Kafka."""
    read_stream_df = spark.readStream.format('kafka')
    for option, value in build_kafka_options(kafka_settings).items():
        read_stream_df = read_stream_df.option(option, value)
    return read_stream_df.option('subscribe', topic).load()


def read_restaurant_subscribers(spark: SparkSession, postgres_settings: dict) -> DataFrame:
    """Читает подписчиков ресторанов из базы PostgreSQL и оставляет нужные колонки."""
    return (spark.read
            .format('jdbc')
            .option('url', postgres_settings['url'])
            .option('driver', 'org.postgresql.Driver')
            .option('dbtable', postgres_settings['table'])
            .option('user', postgres_settings['user'])
            .option('password', postgres_settings['password'])
            .load()
            .select('restaurant_id', 'client_id'))


# --- Функции обработки ---

def parse_campaign_messages(raw_stream_df: DataFrame,
                            incoming_message_schema: StructType) -> DataFrame:
    """Десериализует JSON из value и оставляет только актуальные акции.

    Время берётся функцией Spark current_timestamp(): она вычисляется на исполнителе
    для каждого микробатча, поэтому фильтр актуальности не «застывает» на старте.
    """
    current_ts_utc = F.unix_timestamp(F.current_timestamp())

    return (raw_stream_df
            .withColumn('value', F.col('value').cast(StringType()))
            .withColumn('event', F.from_json(F.col('value'), incoming_message_schema))
            .select('event.*')
            .filter((F.col('adv_campaign_datetime_start') < current_ts_utc)
                    & (F.col('adv_campaign_datetime_end') > current_ts_utc)))


def join_campaigns_with_subscribers(campaigns_df: DataFrame,
                                    subscribers_df: DataFrame,
                                    feedback_columns: list) -> DataFrame:
    """Размножает акции на подписчиков и добавляет время срабатывания."""
    return (campaigns_df
            .join(subscribers_df, 'restaurant_id')
            .withColumn('trigger_datetime_created',
                        F.unix_timestamp(F.current_timestamp()).cast(LongType()))
            .select(*feedback_columns))


# --- Функции записи ---

def write_batch_to_postgres(batch_df: DataFrame, postgres_settings: dict) -> None:
    """Записывает батч в таблицу фидбэков локального PostgreSQL."""
    (batch_df
     .withColumn('feedback', F.lit(None).cast(StringType()))
     .write
     .format('jdbc')
     .option('url', postgres_settings['url'])
     .option('driver', 'org.postgresql.Driver')
     .option('dbtable', postgres_settings['table'])
     .option('user', postgres_settings['user'])
     .option('password', postgres_settings['password'])
     .mode('append')
     .save())


def write_batch_to_kafka(batch_df: DataFrame, kafka_settings: dict,
                         feedback_columns: list) -> None:
    """Сериализует триггеры в JSON и отправляет в выходной топик Kafka."""
    (batch_df
     .withColumn('value', F.to_json(F.struct(*feedback_columns)))
     .select('value')
     .write
     .format('kafka')
     .options(**build_kafka_options(kafka_settings))
     .option('topic', kafka_settings['topic_out'])
     .save())


def foreach_batch_function(batch_df: DataFrame, batch_id: int) -> None:
    """Обрабатывает один микробатч: пишет в PostgreSQL и отправляет триггеры в Kafka."""
    batch_df.persist()
    try:
        write_batch_to_postgres(batch_df, POSTGRES_LOCAL_SETTINGS)
        write_batch_to_kafka(batch_df, KAFKA_SETTINGS, FEEDBACK_COLUMNS)
    finally:
        batch_df.unpersist()


# --- Сборка пайплайна ---

def main() -> None:
    spark = create_spark_session(APP_NAME, SPARK_JARS_PACKAGES)

    raw_stream_df = read_kafka_stream(spark, KAFKA_SETTINGS, KAFKA_SETTINGS['topic_in'])
    actual_campaigns_df = parse_campaign_messages(raw_stream_df, INCOMING_MESSAGE_SCHEMA)
    subscribers_df = read_restaurant_subscribers(spark, POSTGRES_REMOTE_SETTINGS)
    result_df = join_campaigns_with_subscribers(actual_campaigns_df, subscribers_df,
                                                FEEDBACK_COLUMNS)

    (result_df.writeStream
     .foreachBatch(foreach_batch_function)
     .option('checkpointLocation', CHECKPOINT_LOCATION)
     .start()
     .awaitTermination())


if __name__ == '__main__':
    main()
