ARG SPARK_IMAGE=apache/spark:3.5.10
FROM ${SPARK_IMAGE}

# delta-core_<scala> before Delta 3.0, delta-spark_<scala> from 3.0.
ARG DELTA_ARTIFACT=delta-spark_2.12
ARG DELTA_VERSION=3.3.3
ARG POSTGRES_JDBC_VERSION=42.7.15

ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"

# ADD gives files downloaded from a URL mode 600 (root only), hence a+r.
ADD --chmod=a+r \
    "https://repo1.maven.org/maven2/io/delta/${DELTA_ARTIFACT}/${DELTA_VERSION}/${DELTA_ARTIFACT}-${DELTA_VERSION}.jar" \
    "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
    "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
    ${SPARK_HOME}/jars/

# Spark's warehouse dir is relative to the workdir; /spark-warehouse is the volume.
WORKDIR /

ENTRYPOINT ["spark-submit"]
CMD ["--help"]
