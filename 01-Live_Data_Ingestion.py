# Databricks notebook source
# Install required feedparser library for RSS financial news feeds
%pip install feedparser

import time
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
import feedparser
import os
import shutil

# Define the schema for our incoming streaming data
schema = StructType([
    StructField("title", StringType(), True),
    StructField("summary", StringType(), True),
    StructField("link", StringType(), True),
    StructField("published", StringType(), True),
    StructField("ingest_timestamp", TimestampType(), True)
])

# Automatically target user space for landing raw json files
current_user = spark.sql("SELECT current_user()").collect()[0][0]
storage_dir = f"/Workspace/Users/{current_user}/finpulse_agent/data/bronze_news"

# Clean up any existing raw data folder safely
if os.path.exists(f"/Workspace/Users/{current_user}/finpulse_agent/data"):
    shutil.rmtree(f"/Workspace/Users/{current_user}/finpulse_agent/data")

# FIX: Setup isolated DBFS directory paths for Spark checkpoints which are allowed
spark_checkpoint_dir = f"dbfs:/tmp/{current_user}/finpulse_agent/checkpoints"

print(f"JSON landing directory: {storage_dir}")
print("Environment paths re-configured for secure Serverless Spark execution.")

# COMMAND ----------

import json
from datetime import datetime

RSS_URL = "https://finance.yahoo.com/news/rssindex"

def fetch_and_save_live_data():
    print(f"Fetching latest market updates from {RSS_URL}...")
    feed = feedparser.parse(RSS_URL)
    
    # Use the safe directory from cell 1
    os.makedirs(storage_dir, exist_ok=True)
    
    current_batch = []
    for entry in feed.entries[:10]:
        record = {
            "title": entry.get("title", ""),
            "summary": entry.get("summary", ""),
            "link": entry.get("link", ""),
            "published": entry.get("published", ""),
            "ingest_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        current_batch.append(record)
        
    if current_batch:
        file_path = f"{storage_dir}/batch_{int(time.time())}.json"
        with open(file_path, "w") as f:
            json.dump(current_batch, f)
        print(f"Successfully landed {len(current_batch)} new financial articles into secure Workspace Bronze area.")
    else:
        print("No new updates found.")

fetch_and_save_live_data()

# COMMAND ----------

import pyspark.sql.functions as F

# 1. Re-define the explicit workspace source directory path
current_user = spark.sql("SELECT current_user()").collect()[0][0]
storage_dir = f"/Workspace/Users/{current_user}/finpulse_agent/data/bronze_news"

# 2. Build the streaming reader targeting the workspace
streaming_raw_df = (spark.readStream
                    .schema(schema)
                    .json(storage_dir)) 

# 3. Add the metadata timestamp
streaming_processed_df = streaming_raw_df.withColumn("spark_processed_timestamp", F.current_timestamp())

# 4. Use workspace path for checkpoint location (serverless compatible)
checkpoint_path = f"/Workspace/Users/{current_user}/finpulse_agent/checkpoints/finpulse_gold_news"

# 5. Write the streaming micro-batch to Delta table
query = (streaming_processed_df.writeStream
         .format("delta")
         .option("checkpointLocation", checkpoint_path)
         .trigger(availableNow=True)
         .outputMode("append")
         .toTable("finpulse_gold_news")) 

query.awaitTermination()

print("Spark Structured Streaming micro-batch successfully completed!")
print("Your live data is now saved securely inside the managed Delta Table: 'finpulse_gold_news'")

# COMMAND ----------

# Query the newly created managed Delta Table to verify records
display(spark.sql("SELECT * FROM finpulse_gold_news ORDER BY spark_processed_timestamp DESC LIMIT 5"))

# COMMAND ----------

import pandas as pd

class FinPulseAgentSystem:
    def __init__(self, delta_table_name):
        self.table_name = delta_table_name
        
    def retrieval_agent(self, query_keyword=None):
        """Agent 1: Specialized in scanning Delta Lake for relevant market context"""
        print("[Agent 1: Retrieval Specialist] Scanning finpulse_gold_news for latest entries...")
        
        # Load the latest state of our Delta Table into a DataFrame
        df = spark.table(self.table_name).orderBy(F.col("spark_processed_timestamp").desc()).limit(10).toPandas()
        
        if query_keyword:
            filtered_df = df[df['title'].str.contains(query_keyword, case=False) | df['summary'].str.contains(query_keyword, case=False)]
            return filtered_df
        return df

    def analyst_agent(self, user_query):
        """Agent 2: Specialized in analyzing raw headlines and synthesizing market briefs"""
        print("[Agent 2: Market Analyst] Processing query and evaluating sentiment data...")
        
        # Simple routing rule based on the user's focus keyword
        keyword = None
        if "inflation" in user_query.lower() or "fed" in user_query.lower():
            keyword = "Fed"
        elif "bond" in user_query.lower():
            keyword = "Bond"
            
        # Call the Retrieval Agent tool to fetch context from Delta Lake
        context_data = self.retrieval_agent(query_keyword=keyword)
        
        print(f"[Agent 2: Market Analyst] Found {len(context_data)} highly relevant data points. Synthesizing executive brief...\n")
        print("="*80)
        print(f"FINPULSE EXECUTIVE BRIEF GENERATED ON: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"User Objective: {user_query}")
        print("="*80)
        
        if context_data.empty:
            print("No recent anomalies found in the Delta Lake matching that specific sector trend.")
        else:
            for idx, row in context_data.iterrows():
                print(f"\n📢 TRENDING: {row['title']}")
                print(f"   Summary: {row['summary']}")
                print(f"   Source: {row['link']}")
        print("="*80)

# Initialize the Multi-Agent System
agent_system = FinPulseAgentSystem(delta_table_name="finpulse_gold_news")

# COMMAND ----------

# Query the system about macro trends picked up by your real-time stream
agent_system.analyst_agent("Analyze the latest updates regarding macro inflation and the Fed directives.")

# COMMAND ----------

