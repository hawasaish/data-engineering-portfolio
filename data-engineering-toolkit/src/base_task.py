import os

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

from pyspark.sql import SparkSession
from transaction_loader import Transaction, TransactionValidator
from transaction_processor import TransactionProcessor, TransactionReport


def main():

    spark = (
        SparkSession.builder
        .appName("TransactionProcessing")
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )

    try:
        # Load raw transactions
        transaction = Transaction(spark)
        raw_transactions = transaction.load_transactions()

        # Validate raw transactions
        validator = TransactionValidator(spark)
        valid_raw_txns = validator.validate_transactions(raw_transactions)

        # Remove duplicate transactions
        clean_txns = validator.remove_duplicates(valid_raw_txns)

        # Categorize transactions
        categorize = TransactionProcessor(spark)
        categorized_txns = categorize.categorize_transaction(clean_txns)

        # Total successful transaction amount per account
        total_amount_per_account = categorize.calculate_account_balance(categorized_txns)

        # Identify transactions breaching the threshold
        high_value_txns = categorize.identify_high_value_transactions(categorized_txns)

        # Generate account summary report
        report_generator = TransactionReport(spark)
        account_summary = report_generator.generate_account_summary(high_value_txns)

        logger.info("All tasks under transaction processing completed successfully!")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
