$jars = @(
  "io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar",
  "io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar",
  "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar",
  "org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar",
  "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar",
  "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
  "org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"
)
$base = "https://repo1.maven.org/maven2"
if (-not (Test-Path spark\jars)) { New-Item -ItemType Directory -Force -Path spark\jars | Out-Null }
foreach ($p in $jars) {
  $filename = Split-Path $p -Leaf
  Write-Host "Downloading $filename ..."
  Invoke-WebRequest -Uri "$base/$p" -OutFile "spark\jars\$filename"
}