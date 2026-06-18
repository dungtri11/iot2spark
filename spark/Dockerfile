FROM apache/spark:3.5.1

# Reset the image's k8s-oriented entrypoint so our CMD runs directly.
ENTRYPOINT []

USER root

ENV SPARK_HOME=/opt/spark \
    IVY_DIR=/opt/ivy \
    SPARK_PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"

# Pre-resolve the connector jars at build time so startup needs no network
# and is fast/repeatable.
RUN mkdir -p "$IVY_DIR" && \
    printf "print('ivy warmup ok')\n" > /tmp/noop.py && \
    "$SPARK_HOME/bin/spark-submit" \
      --packages "$SPARK_PACKAGES" \
      --conf spark.jars.ivy="$IVY_DIR" \
      /tmp/noop.py && \
    rm -f /tmp/noop.py && \
    chmod -R a+rwx "$IVY_DIR"

WORKDIR /app
COPY stream_processor.py .

CMD "$SPARK_HOME/bin/spark-submit" \
    --master "local[*]" \
    --packages "$SPARK_PACKAGES" \
    --conf spark.jars.ivy="$IVY_DIR" \
    /app/stream_processor.py
