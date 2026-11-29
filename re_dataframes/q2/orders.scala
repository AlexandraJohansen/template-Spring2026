import org.apache.spark.sql.{Dataset, DataFrame, SparkSession, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.expressions._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.udf

object Q2 {

    def main(args: Array[String]) = {  // this is the entry point to our code
        // do not change this function
        val spark = getSparkSession()
        import spark.implicits._
        val (c, o, i) = getDF(spark)
        val counts = doOrders(c, o, i)
        saveit(counts, "dataframes_q2")
    }

    // Column names used by doOrders (rename in getDF's schemas if the real files differ):
    //   customers: CustomerID, Country
    //   orders:    InvoiceNo, CustomerID
    //   items:     InvoiceNo, Quantity, UnitPrice
    def doOrders(customers: DataFrame, orders: DataFrame, items: DataFrame): DataFrame = {
        // the customer with a missing id gets the id "blank" (in both tables, so they still match)
        val cust = customers
            .select("CustomerID", "Country")
            .na.fill("blank", Seq("CustomerID"))
            .withColumnRenamed("CustomerID", "custKey")
        val ord = orders
            .select("InvoiceNo", "CustomerID")
            .na.fill("blank", Seq("CustomerID"))

        // total amount spent on each order
        val totals = items
            .selectExpr("InvoiceNo as itemInvoice", "Quantity * UnitPrice as amount")
            .groupBy("itemInvoice")
            .agg(sum("amount").alias("orderTotal"))

        // order -> country, then attach the order total
        ord
            .join(cust, ord("CustomerID") === cust("custKey"))
            .join(totals, ord("InvoiceNo") === totals("itemInvoice"))
            .groupBy("Country")
            .agg(countDistinct("InvoiceNo").alias("numOrders"),
                 avg("orderTotal").alias("avgSpent"))
    }

    def getDF(spark: SparkSession): (DataFrame, DataFrame, DataFrame) = {
        // TODO: replace the three paths, separators, header options and schemas with the real ones.
        // On the cluster run:  hadoop fs -ls /datasets/orders
        // and for each file:   hadoop fs -cat /datasets/orders/FILE | head -3
        val customersSchema = StructType(Array(
            StructField("CustomerID", StringType, nullable = true),
            StructField("Country",    StringType, nullable = true)
        ))
        val ordersSchema = StructType(Array(
            StructField("InvoiceNo",  StringType, nullable = true),
            StructField("CustomerID", StringType, nullable = true)
        ))
        val itemsSchema = StructType(Array(
            StructField("InvoiceNo", StringType,  nullable = true),
            StructField("Quantity",  IntegerType, nullable = true),
            StructField("UnitPrice", DoubleType,  nullable = true)
        ))

        val customers = spark.read.format("csv").option("sep", "\t").option("header", "true")
            .schema(customersSchema).load("/datasets/orders/CUSTOMERS_FILE")
        val orders = spark.read.format("csv").option("sep", "\t").option("header", "true")
            .schema(ordersSchema).load("/datasets/orders/ORDERS_FILE")
        val items = spark.read.format("csv").option("sep", "\t").option("header", "true")
            .schema(itemsSchema).load("/datasets/orders/ITEMS_FILE")
        (customers, orders, items)
    }

    def getSparkSession(): SparkSession = {
        val spark = SparkSession.builder().getOrCreate()
        spark
    }

    def getTestDF(spark: SparkSession): (DataFrame, DataFrame, DataFrame) = {
        // don't forget the spark.implicits
        import spark.implicits._
        // return 3 dfs (customers, orders, items)
        val customers = Seq[(Option[String], String)](
            (Some("C1"), "UK"),
            (Some("C2"), "France"),
            (None,       "Germany")          // the customer with a missing id
        ).toDF("CustomerID", "Country")

        val orders = Seq[(String, Option[String])](
            ("O1", Some("C1")),
            ("O2", Some("C1")),
            ("O3", Some("C2")),
            ("O4", None)                      // belongs to the customer with the missing id
        ).toDF("InvoiceNo", "CustomerID")

        val items = Seq(
            ("O1", 2, 10.0),   // O1 = 20 + 5 = 25
            ("O1", 1,  5.0),
            ("O2", 3,  5.0),   // O2 = 15
            ("O3", 1, 20.0),   // O3 = 20
            ("O4", 4,  2.0)    // O4 = 8
        ).toDF("InvoiceNo", "Quantity", "UnitPrice")

        (customers, orders, items)
    }

    def expectedOutput(spark: SparkSession) = {
        import spark.implicits._
        // UK: orders O1 (25) and O2 (15) -> 2 orders, average 20.0
        // France: O3 (20) -> 1 order, 20.0     Germany: O4 (8) -> 1 order, 8.0
        Seq(
            ("UK",      2L, 20.0),
            ("France",  1L, 20.0),
            ("Germany", 1L,  8.0)
        ).toDF("Country", "numOrders", "avgSpent")
    }

    def saveit(counts: DataFrame, name: String) = {
      counts.write.format("csv").mode("overwrite").save(name)
    }

}
