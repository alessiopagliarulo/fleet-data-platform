package fleet

import java.time.{LocalDate, YearMonth}

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

/** Daily per-pickup-zone metrics for one TLC month, read from and written to the MinIO lake.
  * Mirrors dw.vw_daily_zone_metrics (rolling 7 day trips, daily revenue rank).
  */
object DailyZoneMetrics {

  /** Same month filter as the warehouse load: pickup inside [month start, next month start). */
  def inMonth(raw: DataFrame, month: String): DataFrame = {
    val start = LocalDate.parse(month + "-01")
    raw.filter(
      col("tpep_pickup_datetime") >= lit(start.toString).cast("timestamp") &&
        col("tpep_pickup_datetime") < lit(start.plusMonths(1).toString).cast("timestamp")
    )
  }

  /** "YYYY-MM" or an inclusive "YYYY-MM:YYYY-MM" range -> the months, in order. */
  def parseMonths(arg: String): Seq[String] = {
    val m = """(\d{4}-\d{2})(?::(\d{4}-\d{2}))?""".r
    arg match {
      case m(from, to) =>
        val first = YearMonth.parse(from)
        val last = YearMonth.parse(Option(to).getOrElse(from))
        require(!last.isBefore(first), s"range end before start: $arg")
        Iterator.iterate(first)(_.plusMonths(1)).takeWhile(!_.isAfter(last)).map(_.toString).toSeq
      case _ => throw new IllegalArgumentException("usage: DailyZoneMetrics YYYY-MM or YYYY-MM:YYYY-MM")
    }
  }

  /** Per-month raw files -> the trips that count for each month (own pickup filter per file), then metrics. */
  def metrics(rawByMonth: Seq[(String, DataFrame)]): DataFrame =
    compute(rawByMonth.map { case (month, raw) => inMonth(raw, month).select(Used.map(col): _*) }.reduce(_ union _))

  // union is positional and TLC schemas drift between years, so keep only the columns compute reads.
  private val Used = Seq("tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "total_amount", "trip_distance")

  /** Raw TLC trips (extra columns allowed) -> one row per pickup date and pickup zone. */
  def compute(trips: DataFrame): DataFrame = {
    val daily = trips
      .withColumn("pickup_date", to_date(col("tpep_pickup_datetime")))
      .withColumn(
        "duration_min",
        when(
          col("tpep_dropoff_datetime") >= col("tpep_pickup_datetime"),
          (unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))) / 60.0
        )
      )
      .groupBy("pickup_date", "PULocationID")
      .agg(
        count(lit(1)).as("trips"),
        sum("total_amount").as("revenue"),
        sum("trip_distance").as("miles"),
        avg("duration_min").as("avg_duration_min")
      )
      .withColumnRenamed("PULocationID", "pu_zone_id")
      .withColumn("year", year(col("pickup_date")))
      .withColumn("month", month(col("pickup_date")))
    // Rows, not calendar days, exactly like the warehouse view. Within one month: no look-back into the previous one.
    val rolling = Window.partitionBy("pu_zone_id", "year", "month").orderBy("pickup_date").rowsBetween(-6, 0)
    val byRevenue = Window.partitionBy("pickup_date").orderBy(col("revenue").desc)
    daily
      .withColumn("revenue_per_mile", when(col("miles") =!= 0, col("revenue") / col("miles")))
      .withColumn("trips_rolling_7d", sum("trips").over(rolling))
      .withColumn("revenue_rank", rank().over(byRevenue))
  }

  def main(args: Array[String]): Unit = {
    require(args.length == 1, "usage: DailyZoneMetrics YYYY-MM or YYYY-MM:YYYY-MM")
    val label = args(0)
    val months = parseMonths(label)
    val bucket = sys.env.getOrElse("LAKE_BUCKET", "lake")
    val spark = SparkSession
      .builder()
      .appName(s"daily_zone_metrics[$label]")
      .config("spark.hadoop.fs.s3a.endpoint", sys.env.getOrElse("MINIO_ENDPOINT", "http://minio:9000"))
      .config("spark.hadoop.fs.s3a.access.key", sys.env("MINIO_ACCESS_KEY"))
      .config("spark.hadoop.fs.s3a.secret.key", sys.env("MINIO_SECRET_KEY"))
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
      // Overwrite only the year=/month= partition this run writes, so reruns are idempotent.
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      .getOrCreate()
    val t0 = System.nanoTime()
    val rawByMonth = months.map { m =>
      val Array(year, mm) = m.split("-")
      m -> spark.read.parquet(s"s3a://$bucket/raw/yellow/year=$year/month=$mm/")
    }
    val result = metrics(rawByMonth).cache()
    val rowsWritten = result.count()
    val tripsInMonth = result.agg(sum("trips")).head().getLong(0) // from the cached result: no second read
    result
      .coalesce(1) // a few thousand rows: one file, not one per shuffle partition
      .write
      .mode(SaveMode.Overwrite)
      .partitionBy("year", "month")
      .parquet(s"s3a://$bucket/curated/daily_zone_metrics/")
    val seconds = (System.nanoTime() - t0) / 1e9
    println(f"""{"months": "$label", "trips_in_month": $tripsInMonth, "rows_written": $rowsWritten, "seconds": $seconds%.1f}""")
    spark.stop()
  }
}
