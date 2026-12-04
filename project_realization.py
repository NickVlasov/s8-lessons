import os
import time

from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, to_json, col, lit, struct
from pyspark.sql.types import StructType, StructField, StringType, LongType

# --- Kafka ---
KAFKA_BOOTSTRAP = 'kafka-bootstrap.de.education-services.ru:9094'
KAFKA_USER = 'ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1'
KAFKA_PASSWORD = 'lLMKQHontFp8WbLxfR5ThBVxu0ayofLF'
TOPIC_IN = 'student.topic.ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1'
TOPIC_OUT = 'student.topic.ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1.output'

# --- локальный Postgres в Docker: сюда пишем фидбэки ---
POSTGRES_LOCAL = {
    'url': 'jdbc:postgresql://localhost:5432/de',
    'user': 'jovyan',
    'password': 'jovyan',
}

# --- удалённый Postgres курса: отсюда читаем подписчиков ---
POSTGRES_REMOTE = {
    'url': 'jdbc:postgresql://rc1a-fswjkpli01zafgjm.mdb.yandexcloud.net:6432/de',
    'user': 'student',
    'password': 'de-student',
}


# метод для записи данных в 2 target: в PostgreSQL для фидбэков и в Kafka для триггеров
def foreach_batch_function(df, epoch_id):
    # сохраняем df в памяти, чтобы не пересчитывать дважды (для Postgres и для Kafka)
    df.persist()

    # записываем df в PostgreSQL с полем feedback (NULL)
    (df
     .withColumn('feedback', lit(None).cast(StringType()))
     .write
     .format('jdbc')
     .option('url', POSTGRES_LOCAL['url'])
     .option('dbtable', 'subscribers_feedback')
     .option('user', POSTGRES_LOCAL['user'])
     .option('password', POSTGRES_LOCAL['password'])
     .option('driver', 'org.postgresql.Driver')
     .mode('append')
     .save())

    # создаём df для отправки в Kafka: сериализуем нужные поля в JSON в колонке value
    kafka_df = (df
                .withColumn('value', to_json(struct(
                    col('restaurant_id'),
                    col('adv_campaign_id'),
                    col('adv_campaign_content'),
                    col('adv_campaign_owner'),
                    col('adv_campaign_owner_contact'),
                    col('adv_campaign_datetime_start'),
                    col('adv_campaign_datetime_end'),
                    col('client_id'),
                    col('datetime_created'),
                    col('trigger_datetime_created')
                )))
                .select('value'))

    # отправляем сообщения в выходной топик Kafka
    (kafka_df
     .write
     .format('kafka')
     .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP)
     .option('kafka.security.protocol', 'SASL_SSL')
     .option('kafka.sasl.jaas.config',
             'org.apache.kafka.common.security.scram.ScramLoginModule required '
             f'username="{KAFKA_USER}" password="{KAFKA_PASSWORD}";')
     .option('kafka.sasl.mechanism', 'SCRAM-SHA-512')
     .option('topic', TOPIC_OUT)
     .save())

    # освобождаем память: батч уже записан в оба места
    df.unpersist()


# необходимые библиотеки для интеграции Spark с Kafka и PostgreSQL
spark_jars_packages = ",".join(
        [
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0",
            "org.postgresql:postgresql:42.4.0",
        ]
    )

# создаём spark сессию с необходимыми библиотеками в spark_jars_packages для интеграции с Kafka и PostgreSQL
spark = SparkSession.builder \
    .appName("RestaurantSubscribeStreamingService") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.jars.packages", spark_jars_packages) \
    .getOrCreate()

# читаем из топика Kafka сообщения с акциями от ресторанов 
restaurant_read_stream_df = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP) \
    .option('kafka.security.protocol', 'SASL_SSL') \
    .option('kafka.sasl.jaas.config',
            'org.apache.kafka.common.security.scram.ScramLoginModule required '
            f'username="{KAFKA_USER}" password="{KAFKA_PASSWORD}";') \
    .option('kafka.sasl.mechanism', 'SCRAM-SHA-512') \
    .option('subscribe', TOPIC_IN) \
    .load()


# определяем схему входного сообщения для json
incomming_message_schema = StructType([
    StructField('restaurant_id', StringType()),
    StructField('adv_campaign_id', StringType()),
    StructField('adv_campaign_content', StringType()),
    StructField('adv_campaign_owner', StringType()),
    StructField('adv_campaign_owner_contact', StringType()),
    StructField('adv_campaign_datetime_start', LongType()),
    StructField('adv_campaign_datetime_end', LongType()),
    StructField('datetime_created', LongType()),
])


# определяем текущее время в UTC в секундах, затем округляем до секунд
current_timestamp_utc = int(round(time.time()))

# десериализуем из value сообщения json и фильтруем по времени старта и окончания акции
filtered_read_stream_df = (restaurant_read_stream_df
                           .withColumn('value', col('value').cast(StringType()))
                           .withColumn('event', from_json(col('value'), incomming_message_schema))
                           .select('event.*')
                           .filter((col('adv_campaign_datetime_start') < current_timestamp_utc)
                                   & (col('adv_campaign_datetime_end') > current_timestamp_utc)))

# вычитываем всех пользователей с подпиской на рестораны
subscribers_restaurant_df = spark.read \
    .format('jdbc') \
    .option('url', POSTGRES_REMOTE['url']) \
    .option('driver', 'org.postgresql.Driver') \
    .option('dbtable', 'subscribers_restaurants') \
    .option('user', POSTGRES_REMOTE['user']) \
    .option('password', POSTGRES_REMOTE['password']) \
    .load() \
    .select('restaurant_id', 'client_id')


# джойним данные из сообщения Kafka с пользователями подписки по restaurant_id (uuid)
# добавляем время создания события
result_df = (filtered_read_stream_df
             .join(subscribers_restaurant_df, 'restaurant_id')
             .withColumn('trigger_datetime_created', lit(current_timestamp_utc))
             .select('restaurant_id',
                     'adv_campaign_id',
                     'adv_campaign_content',
                     'adv_campaign_owner',
                     'adv_campaign_owner_contact',
                     'adv_campaign_datetime_start',
                     'adv_campaign_datetime_end',
                     'datetime_created',
                     'client_id',
                     'trigger_datetime_created'))

# запускаем стриминг
result_df.writeStream \
    .foreachBatch(foreach_batch_function) \
    .option('checkpointLocation', 'checkpoint_location') \
    .start() \
    .awaitTermination()
