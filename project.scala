// Load datasets from cloud storage bucket //

// Define file paths in gcloud storage
val crashPath = "gs://tennisonjsparkbucket/CrashData_test_2748136336105233083.csv"
val overdosePath = "gs://tennisonjsparkbucket/vdh-pud-overdose-ed-visits-by-year-and-geography.csv"

// Read in data from csv files into dataframes
val crash = spark.read.option("header", "true").option("inferSchema", "true").csv(crashPath)
val overdose = spark.read.option("header", "true").option("inferSchema", "true").csv(overdosePath)

// import Spark SQl functions 
import org.apache.spark.sql.functions._

// Data Preparation //

// filter to only drug-related crashes since we only want to analyze crashes relevant to overdose behavior
val crashClean = crash.filter(col("Drug Related?") === "Yes")

// standardize geography names to enable clean join with crash data
val crashWithGeography = (
  crashClean
    .withColumn("year", col("Crash Year").cast("int"))
    .withColumn("geography", lower(regexp_replace(col("Physical Juris Name"), "^[0-9]+\\.\\s*", "")))
    .withColumn("geography", regexp_replace(col("geography"), "\\s(county)", ""))
    .withColumn("geography", regexp_replace(col("geography"), "city of ", ""))
    .withColumn("geography", trim(col("geography")))
)

// Aggregate crash data to the same level as overdose data (year and locatlity)
val crashAgg = (
  crashWithGeography
    .groupBy("year", "geography")
    .agg(
      count("*").alias("drug_related_crash_count"),
      sum(col("Persons Injured")).alias("drug_related_crash_injuries")
    )
)

// filter overdose data to all drug, only locality level, exclude combined localities to avoid dupes
val odSelected = (
  overdose
    .filter(col("Overdose ED Visit Drug Type") === "All Drug")
    .filter(col("Overdose ED Visit Patient Geography Level") === "Locality")
    .filter(col("Combined Locality") === "No")
    .withColumn("year", col("Overdose ED Visit Year").cast("int"))
    .withColumn("geography", lower(trim(col("Overdose ED Visit Patient Geography Name"))))
    .withColumn("overdose_rate", col("Overdose ED Visit Rate per 10,000 visits").cast("double"))
    .withColumn("overdose_count", col("Overdose ED Visit Count").cast("int"))
    .select("year", "geography", "overdose_count", "overdose_rate")
)

// Join datasets and print values
val joined = odSelected.join(crashAgg, Seq("geography", "year"))

joined.printSchema()
joined.show(30, false)

println("Crash aggregated rows:")
println(crashAgg.count())

println("Overdose selected rows:")
println(odSelected.count())

println("Joined rows:")
println(joined.count())

//Analysis - group by crash intensity //

// Create buckets based on number of drug-related crashes
// This allows us to compare overdose outcomes across different levels of crash activity
val crashBuckets = joined.withColumn(
  "crash_count_bucket",
  when(col("drug_related_crash_count") <= 5, "Low: 1-5")
    .when(col("drug_related_crash_count") <= 20, "Medium: 6-20")
    .otherwise("High: 21+")
)

// Aggregate results by bucket to answer the key question:
// Do areas with more drug-related crashes also have higher overdose rates?
val bucketSummary = (
  crashBuckets
    .groupBy("crash_count_bucket")
    .agg(
      count("*").alias("locality_year_count"),
      avg("overdose_rate").alias("avg_overdose_rate"),
      avg("overdose_count").alias("avg_overdose_count"),
      avg("drug_related_crash_injuries").alias("avg_drug_related_crash_injuries")
    )
    .sort("crash_count_bucket")
)

bucketSummary.show(false)