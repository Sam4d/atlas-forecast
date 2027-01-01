# Runtime boundaries

Python 3.14.4 runs Arrow ingestion, DuckDB queries and NumPy plus LightGBM training. requirements.txt pins direct packages. Optional Spark 4.1.1 needs a full Java 21 vector module. PyIceberg uses SQLAlchemy and SQLite. Keep broker dependencies outside the offline installation so cached wheels remain sufficient.
