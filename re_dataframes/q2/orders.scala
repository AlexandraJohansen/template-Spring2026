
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

    // customers: CustomerID, Country
    // orders:    InvoiceNo, StockCode, Quantity, InvoiceDate, CustomerID   (one row per order line)
    // items:     StockCode, Description, UnitPrice
    def doOrders(customers: DataFrame, orders: DataFrame, items: DataFrame): DataFrame = {
        // the customer with a missing id gets the id "blank" (in the orders too, so they still match)
        val cust = customers
            .na.fill("blank", Seq("CustomerID"))
            .select(col("CustomerID").alias("custKey"), col("Country"))
        val ord = orders
            .na.fill("blank", Seq("CustomerID"))
        val itm = items
            .select(col("StockCode").alias("itemCode"), col("UnitPrice"))

        // amount of every order line = Quantity * UnitPrice, with the country of the customer
        val lines = ord
            .join(itm, ord("StockCode") === itm("itemCode"))
            .join(cust, ord("CustomerID") === cust("custKey"))
            .selectExpr("Country", "InvoiceNo", "Quantity * UnitPrice as amount")

        // total per order, then number of orders and average order total per country
        lines
            .groupBy("Country", "InvoiceNo")
            .agg(sum("amount").alias("orderTotal"))
            .groupBy("Country")
            .agg(count("*").alias("numOrders"),
                 avg("orderTotal").alias("avgSpent"))
    }

    def getDF(spark: SparkSession): (DataFrame, DataFrame, DataFrame) = {
        // tab separated. Only the first orders file may have a header line, so every file is read
        // without the header option and the header lines are removed by value instead.
        val customersSchema = StructType(Array(
            StructField("CustomerID", StringType, nullable = true),
            StructField("Country",    StringType, nullable = true)
        ))
        val ordersSchema = StructType(Array(
            StructField("InvoiceNo",   StringType,  nullable = true),
            StructField("StockCode",   StringType,  nullable = true),
            StructField("Quantity",    IntegerType, nullable = true),
            StructField("InvoiceDate", StringType,  nullable = true),
            StructField("CustomerID",  StringType,  nullable = true)
        ))
        val itemsSchema = StructType(Array(
            StructField("StockCode",   StringType,  nullable = true),
            StructField("Description", StringType,  nullable = true),
            StructField("UnitPrice",   DoubleType,  nullable = true)
        ))

        // a missing CustomerID is null, so compare through coalesce to keep that row
        val customers = spark.read.format("csv").option("sep", "\t").option("header", "false")
            .schema(customersSchema).load("/datasets/orders/customers.csv")
            .filter(coalesce(col("CustomerID"), lit("")) =!= "CustomerID")
        val orders = spark.read.format("csv").option("sep", "\t").option("header", "false")
            .schema(ordersSchema).load("/datasets/orders/orders-*")
            .filter(coalesce(col("InvoiceNo"), lit("")) =!= "InvoiceNo")
        val items = spark.read.format("csv").option("sep", "\t").option("header", "false")
            .schema(itemsSchema).load("/datasets/orders/items.csv")
            .filter(coalesce(col("StockCode"), lit("")) =!= "StockCode")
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
            (None,       "Bahrain")            // the customer with a missing id
        ).toDF("CustomerID", "Country")

        val items = Seq(
            ("S1", "first item",  10.0),
            ("S2", "second item",  5.0),
            ("S3", "third item",  20.0)
        ).toDF("StockCode", "Description", "UnitPrice")

        val orders = Seq[(String, String, Int, String, Option[String])](
            ("O1", "S1", 2, "12/1/2010 8:26", Some("C1")),   // O1: 2*10 + 1*5 = 25
            ("O1", "S2", 1, "12/1/2010 8:26", Some("C1")),
            ("O2", "S2", 3, "12/2/2010 9:00", Some("C1")),   // O2: 3*5 = 15
            ("O3", "S3", 1, "12/3/2010 9:30", Some("C2")),   // O3: 1*20 = 20
            ("O4", "S1", 1, "12/4/2010 9:45", None)          // O4: 1*10 = 10, customer with the missing id
        ).toDF("InvoiceNo", "StockCode", "Quantity", "InvoiceDate", "CustomerID")

        (customers, orders, items)
    }

    def expectedOutput(spark: SparkSession) = {
        import spark.implicits._
        // UK: O1 (25) and O2 (15) -> 2 orders, average 20.0
        // France: O3 (20) -> 1 order, 20.0       Bahrain: O4 (10) -> 1 order, 10.0
        Seq(
            ("UK",      2L, 20.0),
            ("France",  1L, 20.0),
            ("Bahrain", 1L, 10.0)
        ).toDF("Country", "numOrders", "avgSpent")
    }

    def saveit(counts: DataFrame, name: String) = {
      counts.write.format("csv").mode("overwrite").save(name)
    }

}
