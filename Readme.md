# Real-Time Fraud Detection System

## Architecture

![Fraud detection architecture](./architecture.png)

## Overview

This project detects suspicious financial transactions using Kafka, Spark Structured Streaming, machine learning, rules, MongoDB, and HDFS.

## Project structure

- `bda/frontend/` contains the Streamlit fraud monitoring dashboard.
- `bda/backend/` contains the Kafka producer, Spark streaming job, data and feature code, model scoring, rules, and storage components.
- `bda/docker-compose.yml` starts the complete application stack.

## Key Components

- Multi-source data ingestion from transactions, devices, locations, merchants, behaviour logs, and network security data
- Apache Kafka for event-based message streaming
- Apache Spark Structured Streaming for real-time data cleaning, joining, feature engineering, and window processing
- Unified fraud detection engine combining ML models, rule engines, and behavioural analytics
- Fraud risk assessment for classifying transactions as legitimate, suspicious, or high risk
- MongoDB for live alerts and operational storage
- Hadoop HDFS for historical data retention and analysis
- Fraud monitoring dashboard for centralized visibility

## Summary

The system provides an end-to-end pipeline for detecting fraud in real time while supporting historical analysis and operational monitoring.
