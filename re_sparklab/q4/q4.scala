import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD

object Q4 {
  def main(args: Array[String]) = {  // this is the entry point to our code
    // don't change this function
    val sc = getSC()  // sc variable for your program,
    val myrdd = getRDD(sc) //  get the rdd
    val result = doCities(myrdd)  // main computation
    saveit("spark4output", result)  // save the rdd to HDFS, change the folder name
  }

  def getSC(): SparkContext = { // get the spark context variable
    val conf = new SparkConf().setAppName("Q4").setIfMissing("spark.master", "local[*]")
    SparkContext.getOrCreate(conf)
  }

  def getRDD(sc: SparkContext): RDD[String] = {
    sc.textFile("/datasets/cities")
  }

  def doCities(input: RDD[String]): RDD[(String, (Int, Int, Int))] = {
    // Fields: city=0, state abbreviation=1, state=2, county=3, population=4, zips=5, id=6
    // The file starts with a "Source:" line and a header line; neither has a numeric id,
    // so requiring 7 fields and a numeric id removes them (and any other bad line).
    input
      .map(line => line.split("\t", -1))
      .filter(fields => fields.length == 7 &&
                        fields(6).trim.nonEmpty &&
                        fields(6).trim.forall(c => c.isDigit))
      .map(fields => {
        val name       = fields(0).trim
        val state      = fields(1).trim
        val popText    = fields(4).trim
        val population = if (popText.nonEmpty && popText.forall(c => c.isDigit)) popText.toInt else 0
        val hasCity    = if (name.contains("City")) 1 else 0   // 1 if the name contains "City"
        val noNew      = if (!name.contains("New")) 1 else 0   // 1 if the name does not contain "New"
        (state, (hasCity, noNew, population))
      })
      .reduceByKey({ case ((c1, n1, p1), (c2, n2, p2)) => (c1 + c2, n1 + n2, p1 + p2) })
  }

  def getTestRDD(sc: SparkContext): RDD[String] = {
    // same layout as the real file, including the two lines at the top
    val lines = Seq(
      "Source: https://simplemaps.com/data/us-cities",
      "City\tState Abbreviation\tState\tCounty\tPopulation\tZip Codes (space separated)\tID",
      "Kansas City\tMO\tMissouri\tJackson\t500000\t64101 64102\t1",     // City, no New
      "New York\tNY\tNew York\tNew York\t8000000\t10001\t2",             // no City, New
      "New York City\tNY\tNew York\tNew York\t100000\t10002\t3",         // City, New
      "Springfield\tMO\tMissouri\tGreene\t167000\t65801\t4",             // no City, no New
      "Tiny Town\tMO\tMissouri\tGreene\t\t\t5",                          // empty population counts as 0
      "BADLINE\tonly_two_fields"
    )
    sc.parallelize(lines)
  }

  def expectedOutput(sc: SparkContext): RDD[(String, (Int, Int, Int))] = {
    // MO: Kansas City (1,1,500000) + Springfield (0,1,167000) + Tiny Town (0,1,0) = (1,3,667000)
    // NY: New York (0,0,8000000) + New York City (1,0,100000) = (1,0,8100000)
    sc.parallelize(Seq(
      ("MO", (1, 3, 667000)),
      ("NY", (1, 0, 8100000))
    ))
  }

  def saveit(name: String, counts: RDD[(String, (Int, Int, Int))]) = {
    counts.saveAsTextFile(name)
  }
}
