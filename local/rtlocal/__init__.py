"""Local emulation of the real-time pilot: Kafka, a pipeline stand-in, a SQL endpoint and a probe.

Nothing in this package runs on Databricks. It exists to exercise the Lakeflow SQL, the dbt
project and the latency harness on one machine before a workspace is involved.
"""
