FROM apache/spark:3.4.2

WORKDIR /app

# Copy application code and data
COPY task3_pyspark_pipeline /app/task3_pyspark_pipeline
COPY data /app/data

# Create output directory
RUN mkdir -p /app/output

# Run Spark job
CMD ["/opt/spark/bin/spark-submit", "/app/task3_pyspark_pipeline/pipeline.py"]
