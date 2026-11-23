from pyspark.sql import DataFrame, SparkSession
from common.spark_fills import KAFKA_PKG, read_fills
from pyspark.sql import functions as F

# WHY a new folder: Spark can't reuse a checkpoint after the columns change, and the
# old features_ckpt holds totals that can't be rebuilt once Kafka has expired the fills
CHECKPOINT = "anomaly_detection/state/features_v2_ckpt"


def build_features(fills: DataFrame) -> DataFrame:
    """Buy-side features: what an informed buyer looks like"""
    is_buy = F.col("side") == "BUY"

    return (
        fills.groupBy("token_id", "maker")
        .agg(
            F.sum(F.when(is_buy, F.col("usdc"))).alias("buy_usdc"),        # money put into buys
            F.sum(F.when(is_buy, F.col("shares"))).alias("buy_shares"),    # shares bought
            F.count(F.when(is_buy, 1)).alias("n_buys"),                    # number of buys
            F.sum(F.when(is_buy, F.col("shares"))
                   .otherwise(-F.col("shares"))).alias("net_shares"),     # bought - sold = position held
            F.min(F.when(is_buy, F.col("ts"))).alias("first_buy_ts"),      # how early the wallet got in
            F.max(F.when(is_buy, F.col("ts"))).alias("last_buy_ts"),       # funding after this can't have paid for a bet
        )
        # WHY keep net_shares <= 0: consumers must see a wallet exit its position,
        # otherwise its last positive row stays in their memory forever
        .filter(F.col("n_buys") > 0)
        .withColumn("avg_buy_usdc", F.col("buy_usdc") / F.col("n_buys"))         # average buy size
        .withColumn("avg_buy_price", F.col("buy_usdc") / F.col("buy_shares"))    # low = longshot conviction
        .withColumn("potential_profit", F.col("net_shares") - F.col("buy_usdc"))
    )


if __name__ == "__main__":
    # --- Initialize spark session
    spark = (
        SparkSession.builder.appName("polymarket-coalition")
        .config("spark.jars.packages", KAFKA_PKG)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    features = build_features(read_fills(spark))

    # --- Send features to Kafka topic "features"
    query = (features
        .select(F.col("token_id").alias("key"),
                F.to_json(F.struct("*")).alias("value"))     # row → JSON text, the reverse of from_json
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("topic", "features")
        .option("checkpointLocation", CHECKPOINT)            # Spark's own cursor.txt
        .outputMode("update")
        .start())

    query.awaitTermination()
