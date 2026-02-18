FROM apache/airflow:2.8.0

USER root

# Install Java for PySpark (Debian Bookworm has Java 17)
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless wget && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64

# Copy requirements file (Python 3.8 compatible versions)
COPY airflow-requirements.txt /tmp/requirements.txt

# Fix permissions and switch to airflow user
RUN chown airflow:root /tmp/requirements.txt

USER airflow

# Install Python dependencies
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Download hadoop-aws JARs for PySpark S3 support (must match Hadoop 3.3.2 bundled with PySpark 3.3.4)
RUN wget -q -P /home/airflow/.local/lib/python3.8/site-packages/pyspark/jars/ \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.2/hadoop-aws-3.3.2.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.1026/aws-java-sdk-bundle-1.11.1026.jar
