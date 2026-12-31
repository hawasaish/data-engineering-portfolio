import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

from pyspark.sql import functions as F

class Transaction:
    def __init__(self, spark):
        self.spark = spark

    def load_transactions(self):

        raw_txns = self.spark.read.csv(
            "transaction-processing-engine/data/input/transactions.csv",
            header=True,
            inferSchema=True
        )

        logger.info("Transactions loaded successfully!")

        return raw_txns

class TransactionValidator:
    def __init__(self, spark):
        self.spark = spark

    def validate_transactions(self, raw_transactions):

        # All validation conditions
        validation_conditions = {
            "INVALID_TXN_ID": (
                    F.col("txn_id").isNotNull() &
                    (F.trim(F.col("txn_id")) != "") &
                    F.trim(F.col("txn_id")).startswith("TXN") &
                    (F.length(F.trim(F.col("txn_id"))) == 6)
            ),
            "INVALID_ACCOUNT_ID": (
                    F.col("account_id").isNotNull() &
                    (F.trim(F.col("account_id")) != "") &
                    F.trim(F.col("account_id")).startswith("ACC") &
                    (F.length(F.trim(F.col("account_id"))) == 6)
            ),
            "INVALID_AMOUNT": (
                    F.col("amount").isNotNull() &
                    (F.col("amount") >= 0)
            ),
            "INVALID_CURRENCY": (
                    F.col("currency").isNotNull() &
                    (F.trim(F.col("currency")) != "") &
                    F.col("currency").isin(["EUR","USD","GBP","INR"])
            ),
            "INVALID_TXN_TYPE": (
                    F.col("txn_type").isNotNull() &
                    (F.trim(F.col("txn_type")) != "")
            ),
            "INVALID_STATUS": (
                    F.col("status").isNotNull() &
                    (F.trim(F.col("status")) != "") &
                    F.upper(F.trim(F.col("status"))).isin(
                        "PENDING",
                        "REVERSED",
                        "SUCCESS",
                        "FAILED",
                        "PROCESSING",
                        "COMPLETED"
                    )
            )
        }

        # Generate rejection reasons for each record
        rejection_reasons = [
            F.when(
                ~condition,
                F.lit(reason)
            )
            for reason, condition in validation_conditions.items()
        ]

        validated_df = raw_transactions.withColumn(
            "rejection_reason",
            F.concat_ws(",", *rejection_reasons)
        )

        # Separate valid and rejected transactions
        valid_raw_txns = validated_df.filter(
            F.col("rejection_reason") == ""
        ).drop("rejection_reason")

        rejected_txns = validated_df.filter(
            F.col("rejection_reason") != ""
        )

        # Log validation results
        logger.info("Total input transactions: %s", raw_transactions.count())

        logger.info("Total valid transactions: %s", valid_raw_txns.count())

        logger.info("Total rejected transactions: %s", rejected_txns.count())

        # Save rejected transactions
        rejected_txns.write \
            .mode("overwrite") \
            .option("header", True) \
            .csv("transaction-processing-engine/data/output/rejected_transactions")

        logger.info("Rejected transactions saved to the output directory successfully!")

        return valid_raw_txns

    def remove_duplicates(self, valid_raw_txns):
        # Identify duplicate txn_id
        duplicate_txns = (
            valid_raw_txns
            .groupBy("txn_id")
            .count()
            .filter(F.col("count") > 1)
            .select("txn_id")
            .join(
                valid_raw_txns,
                on="txn_id",
                how="inner"
            )
        )
        logger.info("Number of duplicate transactions: " + str(duplicate_txns.count()))
        duplicate_txns.write \
            .mode("overwrite") \
            .option("header", True) \
            .csv("transaction-processing-engine/data/output/duplicate_transactions")
        logger.info("Duplicate transactions saved to the output directory successfully!")

        # Remove duplicate txn_id
        valid_txns = valid_raw_txns.dropDuplicates(["txn_id"])
        valid_txns.write \
            .mode("overwrite") \
            .option("header", True) \
            .csv("transaction-processing-engine/data/output/clean_transactions")

        logger.info("Clean transactions saved to the output directory successfully!")

        return valid_txns