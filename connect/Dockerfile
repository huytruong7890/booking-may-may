FROM quay.io/debezium/connect:2.7

USER root

# Install tools needed for downloading the connector
RUN microdnf install -y unzip curl \
    && microdnf clean all

# Download and install Confluent S3 Sink Connector directly from Confluent Hub
RUN mkdir -p /kafka/connect/confluentinc-kafka-connect-s3 \
    && curl -sL "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-s3/versions/10.5.0/confluentinc-kafka-connect-s3-10.5.0.zip" \
    -o /tmp/kafka-connect-s3.zip \
    && unzip -q /tmp/kafka-connect-s3.zip -d /tmp/kafka-connect-s3-extracted \
    && cp -r /tmp/kafka-connect-s3-extracted/confluentinc-kafka-connect-s3-10.5.0/lib/* \
    /kafka/connect/confluentinc-kafka-connect-s3/ \
    && rm -rf /tmp/kafka-connect-s3.zip /tmp/kafka-connect-s3-extracted

# Set user back to kafka
USER kafka
