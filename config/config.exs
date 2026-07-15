import Config

config :logger, :console,
  level: :info,
  format: "[$level] $message\n"

config :pipelines, :broadway, debug: false

# Shared Kafka cluster connection info. Both booking_service (producer)
# and payment_service (consumer) point at the same broker list and topic
# so they agree on where to write/read without duplicating the value.
config :booking_service,
  kafka_hosts: [{"localhost", 9092}],
  kafka_topic: "hotel-bookings"

config :payment_service,
  kafka_hosts: [{"localhost", 9092}],
  kafka_topic: "hotel-bookings",
  kafka_group_id: "payment-service-group"

# RabbitMQ connection info for rabbitmq_service. amqp_url follows the
# standard AMQP URI scheme: amqp://user:pass@host:port/vhost.
config :rabbitmq_service,
  amqp_url: "amqp://guest:guest@localhost:5672",
  queue: "hotel-bookings"

# SQS queue URL for sqs_service. Real queue URLs look like
# https://sqs.<region>.amazonaws.com/<account_id>/hotel-bookings — this
# placeholder only works against a local SQS-compatible endpoint
# (e.g. LocalStack) or once replaced with a real queue URL.
config :sqs_service,
  queue_url: "http://localhost:4566/000000000000/hotel-bookings"

# ExAws reads AWS credentials/region from its own :ex_aws config (or from
# the standard AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY/AWS_REGION env vars
# at runtime). The values below point ExAws at a local SQS-compatible
# endpoint so this example doesn't require real AWS credentials to boot.
config :ex_aws,
  access_key_id: "test",
  secret_access_key: "test",
  region: "us-east-1"

config :ex_aws, :sqs,
  scheme: "http://",
  host: "localhost",
  port: 4566

# Port the Prometheus exporter (apps/observability) listens on. Visit
# http://localhost:9568/metrics once any app is running.
config :observability, port: 9568

import_config "#{config_env()}.exs"
