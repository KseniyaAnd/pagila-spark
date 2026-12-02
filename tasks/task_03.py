
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from database import read_table


def task_03(spark: SparkSession) -> DataFrame:
    """
    Task 03: Output the category of movies on which the most money was spent.

    Description:
        Retrieve payment, rental, inventory, film_category, and
        category data.

        Join the tables to connect payments with the categories
        of rented movies.

        Calculate the total amount spent on rentals in each
        category, sort the results in descending order by total
        amount, and select the category with the highest revenue.

    Returns:
        DataFrame: Category with the highest total rental revenue.
    """

    # 1. Read the required tables
    payment_df: DataFrame = read_table(spark, "payment", "payment_id")
    rental_df: DataFrame = read_table(spark, "rental", "rental_id")
    inventory_df: DataFrame = read_table(spark, "inventory", "inventory_id")
    film_category_df: DataFrame = read_table(spark, "film_category", "film_id")
    category_df: DataFrame = read_table(spark, "category", "category_id")

    # 2. Join payments with rentals, inventory, and movie categories
    joined_df: DataFrame = (
        payment_df
        .join(rental_df, on="rental_id", how="inner")
        .join(inventory_df, on="inventory_id", how="inner")
        .join(film_category_df, on="film_id", how="inner")
        .join(category_df, on="category_id", how="inner")
    )

    # 3. Calculate total revenue for each category
    # Sort by total amount and select the category with the highest revenue
    result_df: DataFrame = (
        joined_df
        .groupBy("name")
        .agg(F.sum("amount").alias("total_amount"))
        .orderBy(F.col("total_amount").desc())
        .limit(1)
    )

    # 4. Display the result
    result_df.show()

    return result_df
