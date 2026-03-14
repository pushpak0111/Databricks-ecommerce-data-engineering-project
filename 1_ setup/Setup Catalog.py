# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS  ecommerce;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG ecommerce;

# COMMAND ----------

# As we are using medallion architecture, we are making 3 schemas: bronze, silver, and gold
spark.sql("CREATE SCHEMA IF NOT EXISTS ecommerce.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS ecommerce.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS ecommerce.gold")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW DATABASES FROM ecommerce;

# COMMAND ----------

