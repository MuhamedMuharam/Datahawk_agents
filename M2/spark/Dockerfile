FROM apache/spark:4.0.2

USER root
RUN mkdir -p /opt/spark/extra-jars /tmp/ivy \
    && chown -R spark:spark /opt/spark/extra-jars /tmp/ivy
USER spark
# Resolve connector transitive dependencies at build time, not on every startup.
RUN /opt/spark/bin/spark-submit \
    --master 'local[1]' \
    --conf spark.jars.ivy=/tmp/ivy \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2,org.postgresql:postgresql:42.7.8 \
    /opt/spark/examples/src/main/python/pi.py 1 \
    && cp /tmp/ivy/jars/*.jar /opt/spark/extra-jars/

ENV SPARK_NO_DAEMONIZE=1
ENTRYPOINT ["/opt/spark/sbin/start-connect-server.sh"]
CMD ["--master", "local[2]", "--conf", "spark.sql.session.timeZone=UTC", "--conf", "spark.connect.grpc.binding.address=0.0.0.0", "--conf", "spark.driver.extraClassPath=/opt/spark/extra-jars/*", "--conf", "spark.executor.extraClassPath=/opt/spark/extra-jars/*"]
