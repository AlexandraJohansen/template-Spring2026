import org.apache.spark.sql.{Dataset, DataFrame, SparkSession, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.expressions._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.udf

object Q3 {

    def main(args: Array[String]) = {
        val spark = getSparkSession()
        import spark.implicits._
        val mydf = getDF(spark)
        val answer = doCity(mydf)
        saveit(answer, "everything_q3")
    }

    def registerZipCounter(spark: SparkSession) = {
        val zipCounter = udf({x: String => Option(x) match {
                                 case Some(y) => (y.trim()+" ").split("\\s+").size;
                                 case None => 0}
                             })
        spark.udf.register("zipCounter", zipCounter)
    }

    def doCity(input: DataFrame): DataFrame = {
        // The "Source:" line and the header line have a null id (the id is not a number),
        // so they are removed here. A city with no zips has a null zip, which zipCounter
        // maps to 0, so the zip column must not be filtered.
        input
            .filter(col("id").isNotNull)
            .selectExpr("zipCounter(zip) as numZips")
            .groupBy("numZips")
            .count()
    }

    def getSparkSession(): SparkSession = {
        val spark = SparkSession.builder().getOrCreate()
        registerZipCounter(spark)
        spark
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

    def getTestDF(spark: SparkSession): DataFrame = {
        import spark.implicits._

        // None becomes null in the dataframe
        Seq[(String, String, String, String, Option[Int], Option[String], Option[Long])](
            ("Source: https://simplemaps.com/data/us-cities", "", "", "", None, None, None),        // source line: dropped
            ("CityA", "PA", "Pennsylvania", "CountyA", Some(1000), None,                       Some(1L)),  // 0 zips
            ("CityB", "PA", "Pennsylvania", "CountyB", Some(2000), Some("16801"),              Some(2L)),  // 1 zip
            ("CityC", "PA", "Pennsylvania", "CountyC", Some(3000), Some("16801 16802"),        Some(3L)),  // 2 zips
            ("CityD", "OH", "Ohio",         "CountyD", Some(4000), Some("44101 44102"),        Some(4L)),  // 2 zips
            ("CityE", "OH", "Ohio",         "CountyE", Some(5000), Some("44201 44202 44203"),  Some(5L)),  // 3 zips
            ("CityF", "OH", "Ohio",         "CountyF", None,       None,                       Some(6L)),  // 0 zips
            ("Header", "State Abbreviation", "State", "County", None, Some("Zip Codes (space separated)"), None)  // header: dropped
        ).toDF("name", "stateabbr", "statename", "county", "population", "zip", "id")
    }

    def expectedOutput(spark: SparkSession): DataFrame = {
        import spark.implicits._
        Seq(
            (0, 2L),
            (1, 1L),
            (2, 2L),
            (3, 1L)
        ).toDF("numZips", "numCities")
    }

    def saveit(counts: DataFrame, name: String) = {
        counts.write.format("csv").mode("overwrite").save(name)
    }
}
