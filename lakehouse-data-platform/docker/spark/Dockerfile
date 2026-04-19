FROM apache/spark:3.5.4
USER root
RUN apt-get update && apt-get install -y curl python3-pip && \
    pip3 install pyspark==3.5.4

# Download Iceberg and AWS S3A dependencies for MinIO integration
RUN curl -fSL -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar \
    && mv iceberg-spark-runtime-3.5_2.12-1.5.2.jar /opt/spark/jars/ \
    && curl -fSL -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && mv hadoop-aws-3.3.4.jar /opt/spark/jars/ \
    && curl -fSL -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    && mv aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/

USER 185
