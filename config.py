from secrets import (
    KAFKA_PASSWORD,
    KAFKA_USER,
    POSTGRES_LOCAL_PASSWORD,
    POSTGRES_REMOTE_PASSWORD,
)
from pyspark.sql.types import LongType, StringType, StructField, StructType


KAFKA_SETTINGS = {
    'bootstrap_servers': 'kafka-bootstrap.de.education-services.ru:9094',
    'user': KAFKA_USER,
    'password': KAFKA_PASSWORD,
    'topic_in': 'student.topic.ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1',
    'topic_out': 'student.topic.ep-kafka-13daec12d7be4fe8826dbf9559738f51-g1.output',
}

POSTGRES_LOCAL_SETTINGS = {
    'url': 'jdbc:postgresql://localhost:5432/de',
    'user': 'jovyan',
    'password': POSTGRES_LOCAL_PASSWORD,
    'table': 'subscribers_feedback',
}

POSTGRES_REMOTE_SETTINGS = {
    'url': 'jdbc:postgresql://rc1a-fswjkpli01zafgjm.mdb.yandexcloud.net:6432/de',
    'user': 'student',
    'password': POSTGRES_REMOTE_PASSWORD,
    'table': 'subscribers_restaurants',
}

CHECKPOINT_LOCATION = 'checkpoint_location'

SPARK_JARS_PACKAGES = ','.join([
    'org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0',
    'org.postgresql:postgresql:42.4.0',
])

APP_NAME = 'RestaurantSubscribeStreamingService'

# Схема входного сообщения из Kafka и список колонок фидбэка:
# отражают структуру данных задачи, а не окружения.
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
