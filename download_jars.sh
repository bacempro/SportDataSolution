mkdir -p spark/jars
cd spark/jars

BASE_MVN=https://repo1.maven.org/maven2

# Delta Lake 3.2.0 (Spark 3.5 compatible)
curl -O ${BASE_MVN}/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar
curl -O ${BASE_MVN}/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar

# Kafka connector for Spark Structured Streaming (Spark 3.5.1, Scala 2.12)
curl -O ${BASE_MVN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar
curl -O ${BASE_MVN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar
curl -O ${BASE_MVN}/org/apache/kafka/kafka-clients/3.6.1/kafka-clients-3.6.1.jar
curl -O ${BASE_MVN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

echo "Done. JAR count: $(ls | wc -l)"