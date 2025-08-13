# Merchant Transaction Analysis with PySpark

## 🚀 Project Overview

The goal is to analyze two datasets (`historical_transactions.parquet` and `merchants.csv`) to understand sales patterns. The analysis covers:
- Top merchants by city and month.
- Average sales by merchant and state.
- Peak sales hours by product category.
- Most popular merchant locations and their correlation with product categories.
- A data-driven advisory report for a new merchant.

## 🛠️ Setup and Installation

This solution requires a local Apache Spark installation.

### Prerequisites

1.  **Java 8/11:** Spark runs on the JVM.
    ```bash
    java -version
    ```

2.  **Apache Spark:** Download Spark from the [official website](https://spark.apache.org/downloads.html). Choose a version pre-built for Hadoop.

3.  **Python 3.x:** Ensure you have Python installed.

### Installation Steps

1.  **Download and Unpack Spark:**
    ```bash
    wget [https://archive.apache.org/dist/spark/spark-3.3.1/spark-3.3.1-bin-hadoop3.tgz](https://archive.apache.org/dist/spark/spark-3.3.1/spark-3.3.1-bin-hadoop3.tgz)
    tar xvf spark-3.3.1-bin-hadoop3.tgz
    ```

2.  **Set Environment Variables:**
    Add the following to your shell profile (`.bashrc`, `.zshrc`, etc.) to make Spark accessible from the command line.

    ```bash
    export SPARK_HOME=/path/to/your/spark-3.3.1-bin-hadoop3
    export PATH=$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH
    export PYSPARK_PYTHON=python3
    ```
    Remember to reload your shell profile (`source ~/.bashrc`) or open a new terminal.

3.  **Install PySpark Library:**
    It's recommended to use a virtual environment.
    ```bash
    python3 -m venv spark-env
    source spark-env/bin/activate
    pip install pyspark pyarrow
    ```
    *Note: `pyarrow` is required for efficient conversion between Spark DataFrames and Pandas DataFrames and for working with Parquet files.*

## 📊 Dataset

Place the following files in a `data/` directory within the project's root folder:
- `historical_transactions.parquet`
- `merchants.csv`

The project structure should look like this:

.
├── data/
│   ├── historical_transactions.parquet
│   └── merchants.csv
├── data_analysis.py
├── README.md
└── REPORT.md


## ▶️ How to Run

With the environment set up and the data in place, you can run the analysis script using `spark-submit`. This command executes the PySpark application on your local Spark instance.

1.  Navigate to the project's root directory in your terminal.
2.  Run the script:
    ```bash
    spark-submit data_analysis.py
    ```
3.  The script will print the results of each task to the console. The output for each task is limited to the first 20 rows for brevity.

## 📂 Solution Structure

- **`data_analysis.py`**: The main PySpark script that performs all data cleaning, processing, and analysis tasks.
- **`REPORT.md`**: A detailed report that interprets the results from the script and provides business recommendations.
- **`README.md`**: This file.