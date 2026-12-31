import logging
from unittest import case

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

from pyspark.sql import functions as F

class TransactionProcessor:
    def __init__(self, spark):
        self.spark = spark

    def categorize_transaction(self, cleaned_txns):

        # Categorize transactions based on txn_type
        categorized_txns = cleaned_txns.withColumn(
            "txn_category",
            F.when(
                F.col("txn_type").isin("IMPS", "NEFT", "RTGS"),
                "BANK TRANSFER"
            )
            .when(
                F.col("txn_type").isin("ATM"),
                "CASH WITHDRAWAL"
            )
            .when(
                F.col("txn_type").isin("CARD", "UPI"),
                "DIGITAL TRANSACTION"
            )
        )

        categorized_txns = categorized_txns.withColumn(
            "account_balance_status",
            F.when(
                F.col("status").isin("SUCCESS","COMPLETED"),
                "DEBIT"
            )
            .when(
                F.col("status").isin("FAILED","PENDING","PROCESSING"),
                "NO CHANGE"
            )
            .when(
                F.col("status").isin("REVERSED"),
                "CREDIT"
            )
        )

        categorized_txns.groupBy("txn_category").count().show()
        categorized_txns.groupBy("account_balance_status").count().show()
        #categorized_txns.show()
        logger.info("Transaction categorization completed successfully!")

        return categorized_txns

    def calculate_account_balance(self, categorized_txns):
        total_amount_per_account = categorized_txns.filter(
            F.col("account_balance_status") == "DEBIT"
        )

        total_amount_per_account = (total_amount_per_account
                                    .groupBy("account_id", "currency")
                                    .agg(
                                    F.sum(F.col("amount")).alias("total_txn_amount"),
                                    )
                                )

        logger.info("Total amount per account calculation completed successfully!")

        return total_amount_per_account

    def identify_high_value_transactions(self, categorized_txns):
        # Threshold and all currencies are exchanged in INR for calculation
        threshold = 8000000

        high_value_txns = categorized_txns.withColumn(
            "amount_in_inr",
            F.round(
                (F.when(
                (F.col("currency") == "GBP"),
                (F.col("amount") * 119.09)
                )
                .when(
                    (F.col("currency") == "EUR"),
                    (F.col("amount") * 99.27)
                )
                .when(
                    (F.col("currency") == "USD"),
                    (F.col("amount") * 93.80)
                )
                .when(
                    (F.col("currency") == "INR"),
                    F.col("amount")
                )), 2
            )
        )

        high_value_txns = high_value_txns.withColumn(
            "is_high_value",
            F.when(
                (F.col("amount_in_inr") > threshold),
                "YES"
            )
            .otherwise(
                "NO"
            )
        )

        threshold_breaches = high_value_txns.filter(
            F.col("is_high_value") == "YES"
            ).count()
        #high_value_txns.show(10)
        #high_value_txns.groupBy("is_high_value").count().show()
        logger.info("Number of high value transactions breaching threshold: " + str(threshold_breaches))
        logger.info("Identifying high value transactions completed successfully!")
        return high_value_txns

class TransactionReport:
    def __init__(self, spark):
        self.spark = spark

    def generate_account_summary(self, high_value_txns):
        high_value_txns.createOrReplaceTempView("transactions")
        account_summary = self.spark.sql("""
            SELECT account_id, count(txn_id) AS total_txns,
                ROUND(
                    SUM(
                        CASE
                            WHEN account_balance_status = "DEBIT"
                            THEN amount
                            ELSE 0
                        END
                    ), 2
                ) AS success_amount,
                ROUND(
                    SUM(
                        CASE
                            WHEN status IN ("PENDING", "PROCESSING")
                            THEN amount
                            ELSE 0
                        END
                    ), 2
                ) AS pending_amount,
                SUM(
                    CASE
                        WHEN status = "FAILED"
                        THEN 1
                        ELSE 0
                    END
                )AS failed_txns,
                SUM(
                    CASE
                        WHEN is_high_value = "YES"
                        THEN 1
                        ELSE 0
                    END
                )AS high_value_txns
            FROM transactions
            GROUP BY account_id
            ORDER BY account_id
            """
        )
        logger.info("Account summary generation completed successfully!")

        account_summary.write \
            .mode("overwrite") \
            .option("header", True) \
            .csv("transaction-processing-engine/data/output/account_summary")

        logger.info("Account summary saved to the output directory successfully!")
        return account_summary