FROM bitnami/spark:3.5.0

USER root

# Install pytest and delta-spark without modifying the pre-installed pyspark version
RUN pip install --no-cache-dir pytest && \
    pip install --no-cache-dir --no-deps delta-spark==3.1.0

# Copy spark-defaults.conf to configure Spark to load Delta Lake natively
COPY spark-defaults.conf /opt/bitnami/spark/conf/spark-defaults.conf
RUN chown 1001:1001 /opt/bitnami/spark/conf/spark-defaults.conf

USER 1001
