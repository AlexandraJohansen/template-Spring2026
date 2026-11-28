import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.SparkContext._

object Q2 {

    def main(args: Array[String]) = {
        val sc = getSC()
        val myrdd = getRDD(sc)
        val counts = doCity(myrdd)
        saveit(counts, "everything_q2")
    }

    def getSC(): SparkContext = {
        val conf = new SparkConf().setAppName("cities_rdd")
        SparkContext.getOrCreate(conf)
    }

    def getRDD(sc: SparkContext): RDD[String] = {
        sc.textFile("/datasets/cities")
    }

    def doCity(input: RDD[String]): RDD[(Int, Int)] = {
        // fields: city, state abbreviation, state, county, population, zip codes, id
        // the "Source:" line, the header line and malformed lines do not have a numeric id
        input
            .map(line => line.split("\t", -1))
            .filter(fields => fields.length == 7 &&
                              fields(6).trim.nonEmpty &&
                              fields(6).trim.forall(c => c.isDigit))
            .map(fields => {
                val zips = fields(5).trim
                val zipCount = if (zips.isEmpty) 0 else zips.split("\\s+").length
                (zipCount, 1)
            })
            .reduceByKey(_ + _)
    }

    def getTestRDD(sc: SparkContext): RDD[String] = {
        val lines = Seq(
            "Source: https://simplemaps.com/data/us-cities",
            "City\tState Abbreviation\tState\tCounty\tPopulation\tZip Codes (space separated)\tID",
            "CityA\tPA\tPennsylvania\tCountyA\t1000\t\t1",
            "CityB\tPA\tPennsylvania\tCountyB\t2000\t16801\t2",
            "CityC\tPA\tPennsylvania\tCountyC\t3000\t16801 16802\t3",
            "CityD\tOH\tOhio\tCountyD\t4000\t44101 44102\t4",
            "CityE\tOH\tOhio\tCountyE\t5000\t44201 44202 44203\t5",
            "CityF\tOH\tOhio\tCountyF\t\t\t6",
            "BADLINE\tonly_two_fields"
        )
        sc.parallelize(lines)
    }

    def expectedOutput(sc: SparkContext): RDD[(Int, Int)] = {
        sc.parallelize(Seq(
            (0, 2),
            (1, 1),
            (2, 2),
            (3, 1)
        ))
    }

    def saveit(myrdd: RDD[(Int, Int)], name: String) = {
        myrdd.saveAsTextFile(name)
    }
}
