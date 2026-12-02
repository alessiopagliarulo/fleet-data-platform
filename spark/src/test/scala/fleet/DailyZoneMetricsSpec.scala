package fleet

import java.sql.Timestamp

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class DailyZoneMetricsSpec extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark = SparkSession
    .builder()
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private def trips(rows: (String, String, Int, Double, Double)*) = {
    import spark.implicits._
    rows
      .map { case (pu, doff, zone, miles, amount) =>
        (Timestamp.valueOf(pu), Timestamp.valueOf(doff), zone, miles, amount)
      }
      .toDF("tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "trip_distance", "total_amount")
  }

  test("one zone-day: counts, sums, revenue per mile and mean duration") {
    val out = DailyZoneMetrics
      .compute(
        trips(
          ("2024-01-05 10:00:00", "2024-01-05 10:10:00", 7, 2.0, 10.0),
          ("2024-01-05 11:00:00", "2024-01-05 11:30:00", 7, 3.0, 20.0)
        )
      )
      .collect()
    assert(out.length == 1)
    val r = out.head
    assert(r.getAs[Long]("trips") == 2L)
    assert(r.getAs[Double]("revenue") == 30.0)
    assert(r.getAs[Double]("miles") == 5.0)
    assert(r.getAs[Double]("revenue_per_mile") == 6.0)
    assert(r.getAs[Double]("avg_duration_min") == 20.0)
  }

  test("zero miles gives a null revenue per mile and a negative duration is ignored") {
    val r = DailyZoneMetrics
      .compute(trips(("2024-01-05 10:00:00", "2024-01-05 09:00:00", 7, 0.0, 10.0)))
      .head()
    assert(r.isNullAt(r.fieldIndex("revenue_per_mile")))
    assert(r.isNullAt(r.fieldIndex("avg_duration_min")))
  }

  test("rolling 7 day trips are per zone and the revenue rank is per day") {
    // zone 1 has one trip a day for 8 days (rolling window caps at 7); zone 2 only day 8, higher revenue
    val zone1 = (1 to 8).map(d => (f"2024-01-$d%02d 10:00:00", f"2024-01-$d%02d 10:05:00", 1, 1.0, 10.0))
    val zone2 = Seq(("2024-01-08 12:00:00", "2024-01-08 12:05:00", 2, 1.0, 50.0))
    val out = DailyZoneMetrics.compute(trips(zone1 ++ zone2: _*))
    val z1 = out.filter(col("pu_zone_id") === 1).orderBy("pickup_date").collect().map(_.getAs[Long]("trips_rolling_7d"))
    assert(z1.toSeq == Seq(1L, 2L, 3L, 4L, 5L, 6L, 7L, 7L))
    val day8 = out.filter(col("pickup_date") === lit("2024-01-08").cast("date"))
    val ranks = day8.collect().map(r => r.getAs[Int]("pu_zone_id") -> r.getAs[Int]("revenue_rank")).toMap
    assert(ranks == Map(2 -> 1, 1 -> 2))
  }

  test("month filter keeps only pickups inside the month; totals equal a hand sum over the sample file") {
    val raw = spark.read.parquet(sys.props("fleet.fixture"))
    val month = "2024-01"
    val inScope = DailyZoneMetrics.inMonth(raw, month).cache()
    val expected = inScope.agg(count(lit(1)), sum("total_amount")).head()
    assert(expected.getLong(0) > 0 && expected.getLong(0) < raw.count()) // the sample has stray dates
    val out = DailyZoneMetrics.compute(inScope)
    val got = out.agg(sum("trips"), sum("revenue")).head()
    assert(got.getLong(0) == expected.getLong(0))
    assert(math.abs(got.getDouble(1) - expected.getDouble(1)) < 1e-6)
    assert(out.filter(col("pickup_date") < lit("2024-01-01").cast("date")).count() == 0)
  }

  test("a range equals the union of its months run separately, rolling window and month filter included") {
    // zone 1 trips every day Jan 29 - Feb 3 (the window must not carry Jan into Feb); the Feb file holds a stray Jan pickup
    def day(m: Int, d: Int) = (f"2024-$m%02d-$d%02d 10:00:00", f"2024-$m%02d-$d%02d 10:05:00", 1, 1.0, 10.0)
    val jan = trips((29 to 31).map(day(1, _)) :+ ("2023-12-31 10:00:00", "2023-12-31 10:05:00", 1, 1.0, 10.0): _*)
    val feb = trips((1 to 3).map(day(2, _)) :+ ("2024-01-30 11:00:00", "2024-01-30 11:05:00", 1, 1.0, 10.0): _*)
    val range = DailyZoneMetrics.metrics(Seq("2024-01" -> jan, "2024-02" -> feb))
    val separate = DailyZoneMetrics
      .metrics(Seq("2024-01" -> jan))
      .union(DailyZoneMetrics.metrics(Seq("2024-02" -> feb)))
    assert(range.count() == 6)
    assert(range.collect().toSet == separate.collect().toSet)
    val rolling = range.filter(col("month") === 2).orderBy("pickup_date").collect().map(_.getAs[Long]("trips_rolling_7d"))
    assert(rolling.toSeq == Seq(1L, 2L, 3L))
  }

  test("parseMonths: one month, a range, and bad input") {
    assert(DailyZoneMetrics.parseMonths("2024-03") == Seq("2024-03"))
    assert(DailyZoneMetrics.parseMonths("2023-11:2024-02") == Seq("2023-11", "2023-12", "2024-01", "2024-02"))
    intercept[IllegalArgumentException](DailyZoneMetrics.parseMonths("2024-03:2024-01"))
    intercept[IllegalArgumentException](DailyZoneMetrics.parseMonths("2024"))
  }
}
