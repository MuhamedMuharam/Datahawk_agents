# Spark 4.2.1 (the version of Lab 7) with the Kafka connector and the PostgreSQL JDBC driver baked in,
# so nothing is downloaded when the server starts. Jars in /opt/spark/jars are on Spark's classpath.
#   Kafka:      the connector, its token provider, kafka-clients and commons-pool2 (Lab 7's four jars)
#   PostgreSQL: the JDBC driver; Task 5 reads the warehouse over JDBC (Lab 7 doesn't need it)
# How the server starts, and its settings, are in docker-compose.yml (service spark), as in Lab 7.
FROM apache/spark:4.2.1-python3
USER root
ARG M=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && \
    wget -nv $M/org/apache/spark/spark-sql-kafka-0-10_2.13/4.2.1/spark-sql-kafka-0-10_2.13-4.2.1.jar && \
    wget -nv $M/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.2.1/spark-token-provider-kafka-0-10_2.13-4.2.1.jar && \
    wget -nv $M/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar && \
    wget -nv $M/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar && \
    wget -nv $M/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar
USER spark
