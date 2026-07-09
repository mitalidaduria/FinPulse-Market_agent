# FinPulse-Agent: Real-Time Data Pipeline & Multi-Agent Market Intelligence System

An automated enterprise intelligence assistant that monitors raw macroeconomic RSS feeds, enforces streaming schema invariants, and structures text data into high-performance analytical Gold tables using Databricks Serverless compute.

## Architecture & System Design
**Data Ingestion Layer:** Python-based ingestion framework extracting live streaming macro feeds (Yahoo Finance API).
**Stream Processing Engine:** Spark Structured Streaming optimized with `trigger(availableNow=True)` micro-batches for efficient serverless execution.
**Storage Layer:** ACID-compliant Delta Lake Table (`finpulse_gold_news`) ensuring schema enforcement and time-travel capability.
**AI Orchestration:** A programmatic Multi-Agent coordination framework utilizing a specialized 
**Retrieval Specialist Agent** to query the Delta Lake 
**Market Analyst Agent** to synthesize contextual executive briefs.

## Key Engineering Challenges Solved
**Serverless Path Isolation:** Bypassed restricted local filesystem write blocks (`LocalFilesystemAccessDeniedException`) by segregating internal metadata checkpoints to cloud-backed `dbfs:/tmp` while maintaining the raw landing space in the workspace directory.
**Idempotency & Cost Control:** Implemented micro-batch triggers to prevent infinite compute background loops on serverless infrastructure while ensuring zero data duplication upon streaming restarts. 
