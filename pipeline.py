"""
Two input sources (Kafka/Redpanda + GCP Pub/Sub emulator) -> Beam -> two
outputs: raw events land in Postgres, and events sharing a business key get
merged into business objects, which are written to Postgres AND published
back out to Pub/Sub. Executed on a Flink cluster via Beam's portable Job
Server (FlinkRunner).

This script SUBMITS the pipeline; the streaming execution happens
on the jobmanager/taskmanager containers, not in this container.
"""

import os

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.trigger import (
    AccumulationMode,
    AfterAny,
    AfterProcessingTime,
    AfterWatermark,
    Repeatedly,
)
from apache_beam.transforms.window import FixedWindows

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "my-topic")

FLINK_JOB_SERVER = os.environ.get("FLINK_JOB_SERVER", "beam-job-server:8097")
FLINK_MASTER = os.environ.get("FLINK_MASTER", "jobmanager:8081")
SDK_WORKER_HOST = os.environ.get("SDK_WORKER_HOST", "taskmanager:50000")

PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_DB = os.environ.get("POSTGRES_DB", "pipeline")
PG_USER = os.environ.get("POSTGRES_USER", "homelab")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "changeme")

GOOGLE_CLOUD_PROJECT = os.environ.get("GOOGLE_CLOUD_PROJECT", "local-project")
PUBSUB_INPUT_TOPIC = os.environ.get("PUBSUB_INPUT_TOPIC", "incoming-events")
PUBSUB_INPUT_SUBSCRIPTION = os.environ.get(
    "PUBSUB_INPUT_SUBSCRIPTION", "incoming-events-sub"
)
PUBSUB_OUTPUT_TOPIC = os.environ.get("PUBSUB_OUTPUT_TOPIC", "business-objects")

# Field in each event's JSON payload that ties related events together,
# e.g. {"business_id": "order-42", ...}. Events without this field are
# still written to the raw `events` table, but are skipped from the
# business-object combine path (there's no key to group them by).
BUSINESS_KEY_FIELD = os.environ.get("BUSINESS_KEY_FIELD", "business_id")

# How events get bucketed for combining. A fixed window is required
# because GroupByKey needs windowing on an unbounded stream. Early/repeated
# firing means you see merged results quickly rather than only at window
# close, which matters a lot when testing by hand.
COMBINE_WINDOW_SECONDS = int(os.environ.get("COMBINE_WINDOW_SECONDS", "30"))
COMBINE_EARLY_FIRING_SECONDS = int(
    os.environ.get("COMBINE_EARLY_FIRING_SECONDS", "5")
)


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------


class ReadKafka(beam.DoFn):
    """Plain-Python Kafka source. Native Beam KafkaIO is Java-backed;
    on the portable FlinkRunner it's reachable via the expansion service,
    but for a homelab this simpler DoFn avoids the extra cross-language
    setup and works fine at homelab throughput."""

    def __init__(self, bootstrap_servers, topic, group_id="beam-pipeline"):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id

    def process(self, _):
        import json

        from kafka import KafkaConsumer

        consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            group_id=self.group_id,
        )
        for msg in consumer:
            try:
                yield json.loads(msg.value)
            except json.JSONDecodeError:
                continue


class ReadPubSub(beam.DoFn):
    """Plain-Python Pub/Sub source using a synchronous pull loop against
    the emulator. Creates the topic/subscription if they don't exist yet,
    since the emulator has no persistence across restarts."""

    def __init__(self, project, topic, subscription):
        self.project = project
        self.topic = topic
        self.subscription = subscription

    def process(self, _):
        import json

        from google.api_core.exceptions import (
            AlreadyExists,
            DeadlineExceeded,
            RetryError,
        )
        from google.cloud import pubsub_v1

        publisher = pubsub_v1.PublisherClient()
        subscriber = pubsub_v1.SubscriberClient()

        topic_path = publisher.topic_path(self.project, self.topic)
        subscription_path = subscriber.subscription_path(
            self.project, self.subscription
        )

        try:
            publisher.create_topic(request={"name": topic_path})
        except AlreadyExists:
            pass

        try:
            subscriber.create_subscription(
                request={"name": subscription_path, "topic": topic_path}
            )
        except AlreadyExists:
            pass

        while True:
            try:
                response = subscriber.pull(
                    request={
                        "subscription": subscription_path,
                        "max_messages": 10,
                    },
                    timeout=30,
                )
            except (DeadlineExceeded, RetryError):
                continue

            if not response.received_messages:
                continue

            ack_ids = []
            for received in response.received_messages:
                try:
                    yield json.loads(received.message.data)
                except json.JSONDecodeError:
                    pass
                ack_ids.append(received.ack_id)

            subscriber.acknowledge(
                request={"subscription": subscription_path, "ack_ids": ack_ids}
            )


# ---------------------------------------------------------------------------
# Raw event sink
# ---------------------------------------------------------------------------


class WriteToPostgres(beam.DoFn):
    """Writes every incoming event, from either source, to the raw
    `events` table - the durable record of everything that arrived."""

    def __init__(self, host, dbname, user, password):
        self.host = host
        self.dbname = dbname
        self.user = user
        self.password = password

    def setup(self):
        import psycopg2

        self.conn = psycopg2.connect(
            host=self.host,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
        )

    def _reconnect(self):
        import psycopg2

        try:
            if hasattr(self, "conn") and not self.conn.closed:
                self.conn.close()
        except Exception:
            pass
        self.conn = psycopg2.connect(
            host=self.host,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
        )

    def process(self, element):
        import json

        import psycopg2

        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO events (payload) VALUES (%s)",
                    (json.dumps(element),),
                )
                self.conn.commit()
        except psycopg2.OperationalError:
            # Postgres restarted (or the connection otherwise dropped)
            # underneath a long-running streaming pipeline. Reconnect once
            # and retry, rather than letting this crash the SDK harness.
            self._reconnect()
            with self.conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO events (payload) VALUES (%s)",
                    (json.dumps(element),),
                )
                self.conn.commit()

    def teardown(self):
        if hasattr(self, "conn"):
            self.conn.close()


# ---------------------------------------------------------------------------
# Combine path: key -> window -> group -> merge -> business object
# ---------------------------------------------------------------------------


class KeyByBusinessId(beam.DoFn):
    """Extracts the business key from each event. Events missing the key
    are dropped from this path (they're still in the raw events table via
    the other branch of the pipeline)."""

    def __init__(self, key_field):
        self.key_field = key_field

    def process(self, event):
        key = event.get(self.key_field)
        if key is None:
            return
        yield (str(key), event)


class MergeEventsIntoBusinessObject(beam.DoFn):
    """Merges every event sharing a business key into one business object.
    Merge strategy: shallow dict merge, later events (by arrival order in
    the group) overwrite earlier fields with the same name."""

    def __init__(self, key_field):
        self.key_field = key_field

    def process(self, element):
        key, events = element
        events = list(events)

        merged_fields = {}
        for event in events:
            merged_fields.update(event)

        business_object = {
            self.key_field: key,
            "merged_fields": merged_fields,
            "event_count": len(events),
            "source_events": events,
        }
        yield (key, business_object)


class WriteBusinessObjectToPostgres(beam.DoFn):
    """Upserts the merged business object into business_objects, keyed by
    business_key, then passes the element through unchanged so it can also
    be published to Pub/Sub downstream."""

    def __init__(self, host, dbname, user, password):
        self.host = host
        self.dbname = dbname
        self.user = user
        self.password = password

    def setup(self):
        import psycopg2

        self.conn = psycopg2.connect(
            host=self.host,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
        )

    _UPSERT_SQL = """
        INSERT INTO business_objects (business_key, payload, event_count, updated_at)
        VALUES (%s, %s, %s, now())
        ON CONFLICT (business_key)
        DO UPDATE SET payload = EXCLUDED.payload,
                      event_count = EXCLUDED.event_count,
                      updated_at = now()
        """

    def _reconnect(self):
        import psycopg2

        try:
            if hasattr(self, "conn") and not self.conn.closed:
                self.conn.close()
        except Exception:
            pass
        self.conn = psycopg2.connect(
            host=self.host,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
        )

    def process(self, element):
        import json

        import psycopg2

        key, business_object = element
        params = (
            key,
            json.dumps(business_object),
            business_object["event_count"],
        )
        try:
            with self.conn.cursor() as cur:
                cur.execute(self._UPSERT_SQL, params)
                self.conn.commit()
        except psycopg2.OperationalError:
            # Same Postgres-restart resiliency as WriteToPostgres.
            self._reconnect()
            with self.conn.cursor() as cur:
                cur.execute(self._UPSERT_SQL, params)
                self.conn.commit()
        yield element

    def teardown(self):
        if hasattr(self, "conn"):
            self.conn.close()


class PublishToPubSub(beam.DoFn):
    """Publishes each merged business object back out to a Pub/Sub topic.
    Creates the topic if it doesn't exist yet."""

    def __init__(self, project, topic):
        self.project = project
        self.topic = topic

    def setup(self):
        from google.api_core.exceptions import AlreadyExists
        from google.cloud import pubsub_v1

        self.publisher = pubsub_v1.PublisherClient()
        self.topic_path = self.publisher.topic_path(self.project, self.topic)
        try:
            self.publisher.create_topic(request={"name": self.topic_path})
        except AlreadyExists:
            pass

    def process(self, element):
        import json

        key, business_object = element
        data = json.dumps(business_object).encode("utf-8")
        future = self.publisher.publish(self.topic_path, data=data)
        future.result(timeout=10)
        yield element


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------


def run():
    options = PipelineOptions(
        [
            "--runner=FlinkRunner",
            f"--flink_master={FLINK_MASTER}",
            f"--job_endpoint={FLINK_JOB_SERVER}",
            "--environment_type=EXTERNAL",
            f"--environment_config={SDK_WORKER_HOST}",
            "--streaming",
        ]
    )

    with beam.Pipeline(options=options) as p:
        kafka_events = (
            p
            | "StartKafka" >> beam.Create([None])
            | "ReadKafka" >> beam.ParDo(ReadKafka(KAFKA_BOOTSTRAP, KAFKA_TOPIC))
        )

        pubsub_events = (
            p
            | "StartPubSub" >> beam.Create([None])
            | "ReadPubSub"
            >> beam.ParDo(
                ReadPubSub(
                    GOOGLE_CLOUD_PROJECT,
                    PUBSUB_INPUT_TOPIC,
                    PUBSUB_INPUT_SUBSCRIPTION,
                )
            )
        )

        all_events = (kafka_events, pubsub_events) | "FlattenEvents" >> beam.Flatten()

        # Branch 1: durable raw record of every event, from either source.
        all_events | "WriteRawEvents" >> beam.ParDo(
            WriteToPostgres(PG_HOST, PG_DB, PG_USER, PG_PASSWORD)
        )

        # Branch 2: key -> window -> group -> merge -> business object.
        business_objects = (
            all_events
            | "KeyByBusinessId" >> beam.ParDo(KeyByBusinessId(BUSINESS_KEY_FIELD))
            | "Window"
            >> beam.WindowInto(
                FixedWindows(COMBINE_WINDOW_SECONDS),
                trigger=Repeatedly(
                    AfterAny(
                        AfterWatermark(),
                        AfterProcessingTime(COMBINE_EARLY_FIRING_SECONDS),
                    )
                ),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=60,
            )
            | "GroupByBusinessId" >> beam.GroupByKey()
            | "MergeEvents"
            >> beam.ParDo(MergeEventsIntoBusinessObject(BUSINESS_KEY_FIELD))
        )

        (
            business_objects
            | "WriteBusinessObjects"
            >> beam.ParDo(
                WriteBusinessObjectToPostgres(PG_HOST, PG_DB, PG_USER, PG_PASSWORD)
            )
            | "PublishBusinessObjects"
            >> beam.ParDo(PublishToPubSub(GOOGLE_CLOUD_PROJECT, PUBSUB_OUTPUT_TOPIC))
        )


if __name__ == "__main__":
    run()
