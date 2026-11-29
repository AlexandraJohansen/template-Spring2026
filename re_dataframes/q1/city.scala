
import org.apache.spark.sql.{Dataset, DataFrame, SparkSession, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.expressions._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.udf

object Q1 {

    def main(args: Array[String]) = {  // this is the entry point to our code
        // do not change this function
        val spark = getSparkSession()
        import spark.implicits._
        val mydf = getDF(spark)
        val counts = doCity(mydf)
        saveit(counts, "dataframes_q1")
    }

    def registerZipCounter(spark: SparkSession) = {
        val zipCounter = udf({x: String => Option(x) match {
                                 case Some(y) => (y.trim()+" ").split("\\s+").size;
                                 case None => 0}
                             })
        spark.udf.register("zipCounter", zipCounter) // registers udf with the spark session
    }

    def doCity(input: DataFrame): DataFrame = {
        // The "Source:" line and the header line have a null id (it is not a number),
        // so removing null ids removes exactly those lines.
        // A city with no zips has a null zip; zipCounter maps that to 0, so zip is not filtered.
        val clean = input.filter(col("id").isNotNull)

        // Step 1: one row per (state, county).
        //   cityCount = cities in the county, pop = their population,
        //   smallCount = how many of them have at most 1 zip code.
        //   A county is identified by state + county name, so we group on both.
        val perCounty = clean
            .selectExpr("stateabbr", "county", "population",
                        "int(zipCounter(zip) <= 1) as isSmall")
            .groupBy("stateabbr", "county")
            .agg(count("*").alias("cityCount"),
                 sum("population").alias("pop"),
                 sum("isSmall").alias("smallCount"))
            // 1 if the county has 2 or fewer small cities, else 0
            .selectExpr("stateabbr", "cityCount", "pop", "int(smallCount <= 2) as fewSmall")

        // Step 2: roll the counties up into states (no second table is needed)
        perCounty
            .groupBy("stateabbr")
            .agg(sum("cityCount").alias("numCities"),
                 sum("pop").alias("totalPop"),
                 sum("fewSmall").alias("numCounties"))
    }

    def getDF(spark: SparkSession): DataFrame = {
        // the file has 7 columns: city, state abbreviation, state, county, population, zips, id
        val schema = StructType(Array(
            StructField("name",       StringType,  nullable = true),
            StructField("stateabbr",  StringType,  nullable = true),
            StructField("statename",  StringType,  nullable = true),
            StructField("county",     StringType,  nullable = true),
            StructField("population", IntegerType, nullable = true),
            StructField("zip",        StringType,  nullable = true),
            StructField("id",         LongType,    nullable = true)
        ))

        spark.read
            .format("csv")
            .option("sep", "\t")
            .option("header", "false")
            .schema(schema)
            .load("/datasets/cities")
    }

    def getSparkSession(): SparkSession = {
        val spark = SparkSession.builder().getOrCreate()
        registerZipCounter(spark) // tells the spark session about the UDF
        spark
    }

    def getTestDF(spark: SparkSession): DataFrame = {
        import spark.implicits._ //so you can use .toDF

        // one record per city; None becomes null
        Seq[(String, String, String, String, Option[Int], Option[String], Option[Long])](
            ("Source: https://simplemaps.com/data/us-cities", "", "", "", None, None, None),   // junk line, dropped
            ("City", "State Abbreviation", "State", "County", None, Some("Zip Codes"), None),  // header line, dropped
            // PA / CountyA: zips 0, 1, 2  -> 2 small cities  -> counts
            ("CityA", "PA", "Pennsylvania", "CountyA", Some(1000), None,                      Some(1L)),
            ("CityB", "PA", "Pennsylvania", "CountyA", Some(2000), Some("16801"),             Some(2L)),
            ("CityC", "PA", "Pennsylvania", "CountyA", Some(3000), Some("16801 16802"),       Some(3L)),
            // PA / CountyB: zips 0, 0, 1  -> 3 small cities  -> does not count
            ("CityD", "PA", "Pennsylvania", "CountyB", Some(1000), None,                      Some(4L)),
            ("CityE", "PA", "Pennsylvania", "CountyB", Some(4000), None,                      Some(5L)),
            ("CityF", "PA", "Pennsylvania", "CountyB", Some(4000), Some("16803"),             Some(6L)),
            // OH / CountyC: zips 1  -> 1 small city  -> counts
            ("CityG", "OH", "Ohio",         "CountyC", Some(7000), Some("44101"),             Some(7L)),
            // OH / CountyA has the same name as a PA county but is a different county
            ("CityH", "OH", "Ohio",         "CountyA", Some(500),  Some("44201 44202 44203"), Some(8L))
        ).toDF("name", "stateabbr", "statename", "county", "population", "zip", "id")
    }

    def expectedOutput(spark: SparkSession): DataFrame = {
        import spark.implicits._ //so you can use .toDF
        // PA: 6 cities, population 15000, 1 county with <= 2 small cities (CountyA)
        // OH: 2 cities, population 7500,  2 counties (CountyC with 1 small, CountyA with 0 small)
        Seq(
            ("PA", 6L, 15000L, 1L),
            ("OH", 2L, 7500L,  2L)
        ).toDF("stateabbr", "numCities", "totalPop", "numCounties")
    }

    def saveit(counts: DataFrame, name: String) = {
        counts.write.format("csv").mode("overwrite").save(name)
    }

}
