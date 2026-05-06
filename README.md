# info602-spark-project

## INFO 602 Final Mini Project

This project analyzes the relationship between drug-related crashes and overdose emergency department (ED) visit rates across Virginia locality-years using Apache Spark.

### Proposition

Virginia locality-years with higher numbers of drug-related crashes tend to have higher overdose ED visit rates.

### Data Sources

* VDH PUD Overdose ED Visits by Year and Geography
* CrashData Basic

### Approach

* Clean and standardize geography fields across datasets
* Aggregate crash data to the locality-year level
* Join datasets on locality and year
* Group observations into crash activity buckets and compare overdose rates

### Technology

* Apache Spark (Scala)
* Google Cloud Dataproc
