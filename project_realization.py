import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json, lit, struct, to_json
from pyspark.sql.types import LongType, StringType, StructField, StructType


# --- Конфигурация ---

KAFKA_SETTINGS = {
    'bootstrap_servers': 'kafka-bootstrap.de.education-services.ru:9094',
    'user': 'ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1',
    'password': 'lLMKQHontFp8WbLxfR5ThBVxu0ayofLF',
    'topic_in': 'student.topic.ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1',
    'topic_out': 'student.topic.ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1.output',
}

POSTGRES_LOCAL_SETTINGS = {
    'url': 'jdbc:postgresql://localhost:5432/de',
    'user': 'jovyan',
    'password': 'jovyan',
    'table': 'subscribers_feedback',
}

POSTGRES_REMOTE_SETTINGS = {
    'url': 'jdbc:postgresql://rc1a-fswjkpli01zafgjm.mdb.yandexcloud.net:6432/de',
    'user': 'student',
    'password': 'de-student',
    'table': 'subscribers_restaurants',
}

CHECKPOINT_LOCATION = 'checkpoint_location'

SPARK_JARS_PACKAGES = ','.join([
    'org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0',
    'org.postgresql:postgresql:42.4.0',
])

APP_NAME = 'RestaurantSubscribeStreamingService'

INCOMING_MESSAGE_SCHEMA = StructType([
    StructField('restaurant_id', StringType()),
    StructField('adv_campaign_id', StringType()),
    StructField('adv_campaign_content', StringType()),
    StructField('adv_campaign_owner', StringType()),
    StructField('adv_campaign_owner_contact', StringType()),
    StructField('adv_campaign_datetime_start', LongType()),
    StructField('adv_campaign_datetime_end', LongType()),
    StructField('datetime_created', LongType()),
])

FEEDBACK_COLUMNS = [
    'restaurant_id',
    'adv_campaign_id',
    'adv_campaign_content',
    'adv_campaign_owner',
    'adv_campaign_owner_contact',
    'adv_campaign_datetime_start',
    'adv_campaign_datetime_end',
    'datetime_created',
    'client_id',
    'trigger_datetime_created',
]


# --- Функции чтения ---

def create_spark_session(app_name: str, spark_jars_packages: str) -> SparkSession:
    """Создаёт Spark-сессию с пакетами для Kafka и PostgreSQL."""
    return (SparkSession.builder
            .appName(app_name)
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.jars.packages', spark_jars_packages)
            .getOrCreate())


def build_kafka_read_options(kafka_settings: dict) -> dict:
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


def read_kafka_stream(spark: SparkSession,
                      kafka_settings: dict,
                      topic: str) -> DataFrame:
    """Читает поток сообщений из топика Kafka."""
    read_stream_df = spark.readStream.format('kafka')
    for option, value in build_kafka_read_options(kafka_settings).items():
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

def parse_campaign_messages(raw_stream_df: DataFrame, current_time_utc: int) -> DataFrame:
    """Десериализует JSON из value и оставляет только актуальные акции."""
    return (raw_stream_df
            .withColumn('value', col('value').cast(StringType()))
            .withColumn('event', from_json(col('value'), INCOMING_MESSAGE_SCHEMA))
            .select('event.*')
            .filter((col('adv_campaign_datetime_start') < current_time_utc)
                    & (col('adv_campaign_datetime_end') > current_time_utc)))


def join_campaigns_with_subscribers(campaigns_df: DataFrame,
                                    subscribers_df: DataFrame,
                                    current_time_utc: int) -> DataFrame:
    """Размножает акции на подписчиков и добавляет время срабатывания."""
    return (campaigns_df
            .join(subscribers_df, 'restaurant_id')
            .withColumn('trigger_datetime_created', lit(current_time_utc))
            .select(*FEEDBACK_COLUMNS))


# --- Функции записи ---

def write_batch_to_postgres(batch_df: DataFrame, postgres_settings: dict) -> None:
    """Записывает батч в таблицу фидбэков локального PostgreSQL."""
    (batch_df
     .withColumn('feedback', lit(None).cast(StringType()))
     .write
     .format('jdbc')
     .option('url', postgres_settings['url'])
     .option('driver', 'org.postgresql.Driver')
     .option('dbtable', postgres_settings['table'])
     .option('user', postgres_settings['user'])
     .option('password', postgres_settings['password'])
     .mode('append')
     .save())


def write_batch_to_kafka(batch_df: DataFrame, kafka_settings: dict) -> None:
    """Сериализует триггеры в JSON и отправляет в выходной топик Kafka."""
    (batch_df
     .withColumn('value', to_json(struct(*FEEDBACK_COLUMNS)))
     .select('value')
     .write
     .format('kafka')
     # опции записи собираем из тех же настроек, что и для чтения
     .options(**build_kafka_read_options(kafka_settings))
     .option('topic', kafka_settings['topic_out'])
     .save())


def foreach_batch_function(batch_df: DataFrame, batch_id: int) -> None:
    """Обрабатывает один микробатч: пишет в PostgreSQL и отправляет триггеры в Kafka."""
    batch_df.persist()
    try:
        write_batch_to_postgres(batch_df, POSTGRES_LOCAL_SETTINGS)
        write_batch_to_kafka(batch_df, KAFKA_SETTINGS)
    finally:
        batch_df.unpersist()


# --- Сборка пайплайна ---

def main() -> None:
    current_time_utc = int(round(time.time()))

    spark = create_spark_session(APP_NAME, SPARK_JARS_PACKAGES)

    raw_stream_df = read_kafka_stream(spark, KAFKA_SETTINGS, KAFKA_SETTINGS['topic_in'])
    actual_campaigns_df = parse_campaign_messages(raw_stream_df, current_time_utc)
    subscribers_df = read_restaurant_subscribers(spark, POSTGRES_REMOTE_SETTINGS)
    result_df = join_campaigns_with_subscribers(actual_campaigns_df, subscribers_df,
                                                current_time_utc)

    (result_df.writeStream
     .foreachBatch(foreach_batch_function)
     .option('checkpointLocation', CHECKPOINT_LOCATION)
     .start()
     .awaitTermination())


if __name__ == '__main__':
    main()
