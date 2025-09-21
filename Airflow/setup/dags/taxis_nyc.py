from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import os
import json

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'daily_nyc_taxi_analytics_pyspark',
    default_args=default_args,
    description='Daily NYC Taxi Data Analytics with PySpark',
    schedule='0 2 * * *',  # Run at 2am daily
    start_date=datetime(2025, 5, 1),  # Start from a specific date
    catchup=False,
    tags=['nyc_taxi', 'analytics', 'pyspark'],
)

# Data directory - use locations where Airflow has permissions
DATA_DIR = '/opt/airflow/data'
OUTPUT_DIR = '/opt/airflow/data/analytics_output'

# Ensure output directory exists
def ensure_output_dir():
    os.makedirs(DATA_DIR, exist_ok=True)  # Ensure data dir exists
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    return f"Output directory confirmed: {OUTPUT_DIR}"

# Create data file path for yesterday but use December 2024
def get_yesterday_file_path(**kwargs):
    # In Airflow 2.x+, use logical_date instead of execution_date
    logical_date = kwargs.get('logical_date') or kwargs.get('execution_date')
    
    # If logical_date is not available, try getting it from the task instance
    if not logical_date and 'ti' in kwargs:
        logical_date = kwargs['ti'].dag_run.logical_date
    
    # Fallback to current date if all else fails
    if not logical_date:
        logical_date = datetime.now()
        
    # Get yesterday's day (the day before execution)
    yesterday = logical_date - timedelta(days=1)
    yesterday_day = yesterday.day
    
    # Create a date in December 2024 with yesterday's day
    dec_2024_date = datetime(year=2024, month=12, day=yesterday_day)
    
    # For testing purposes, always use the same file
    file_name = f"yellow_tripdata_2024-12.parquet"
    file_path = os.path.join(DATA_DIR, file_name)
    
    # Store the file path and date for downstream tasks
    kwargs['ti'].xcom_push(key='file_path', value=file_path)
    kwargs['ti'].xcom_push(key='analysis_date', value=dec_2024_date.strftime('%Y-%m-%d'))
    
    return f"Processing file: {file_path} for date: {dec_2024_date.strftime('%Y-%m-%d')}"

# Analyze the taxi data for yesterday using PySpark
def analyze_taxi_data(**kwargs):
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import hour, col, to_date, round, avg, sum, count, when, unix_timestamp
    from pyspark.sql.types import DoubleType
    
    ti = kwargs['ti']
    file_path = ti.xcom_pull(key='file_path', task_ids='get_yesterday_file_path')
    analysis_date = ti.xcom_pull(key='analysis_date', task_ids='get_yesterday_file_path')
    
    # Convert analysis_date string to datetime object
    day = datetime.strptime(analysis_date, '%Y-%m-%d')
    
    try:
        # Initialize Spark session
        spark = SparkSession.builder \
            .appName("NYC Taxi Analysis") \
            .config("spark.driver.memory", "2g") \
            .getOrCreate()

        # Load dataset
        df = spark.read.parquet(file_path)
        
        # Filter by specific day
        target_date = day.strftime('%Y-%m-%d')
        df_day = df.filter(to_date(col("tpep_pickup_datetime")) == target_date)
        
        # Total number of trips
        total_trips = df_day.count()
        
        # Trips per hour
        trips_per_hour = df_day.groupBy(hour("tpep_pickup_datetime").alias("hour")) \
                              .count() \
                              .orderBy("hour") \
                              .collect()
                              
        # Convert to dictionary for easier JSON serialization
        trips_per_hour_dict = {row["hour"]: row["count"] for row in trips_per_hour}
        
        # Total distance traveled
        total_distance = df_day.select(sum("trip_distance")).first()[0]
        
        # Average trip duration (minutes)
        # Use unix_timestamp function to properly convert timestamps to seconds
        df_day = df_day.withColumn(
            "trip_duration",
            (unix_timestamp("tpep_dropoff_datetime") - unix_timestamp("tpep_pickup_datetime")) / 60
        )
        avg_duration = df_day.select(avg("trip_duration")).first()[0]
        
        # Total revenue and average per trip
        total_revenue = df_day.select(sum("total_amount")).first()[0]
        avg_revenue = df_day.select(avg("total_amount")).first()[0]
        
        # Most frequent zones (if they exist)
        top_pickup_zones = None
        top_dropoff_zones = None
        
        if "PULocationID" in df_day.columns:
            top_pickup_zones = df_day.groupBy("PULocationID") \
                              .count() \
                              .orderBy(col("count").desc()) \
                              .limit(5) \
                              .collect()
                              
        if "DOLocationID" in df_day.columns:
            top_dropoff_zones = df_day.groupBy("DOLocationID") \
                               .count() \
                               .orderBy(col("count").desc()) \
                               .limit(5) \
                               .collect()
        
        # Create analysis results dictionary
        results = {
            'date': analysis_date,
            'total_trips': total_trips,
            'total_distance': float(total_distance) if total_distance else 0.0,
            'avg_duration': float(avg_duration) if avg_duration else 0.0,
            'total_revenue': float(total_revenue) if total_revenue else 0.0,
            'avg_revenue': float(avg_revenue) if avg_revenue else 0.0,
            'trips_per_hour': trips_per_hour_dict
        }
        
        # Stop Spark session
        spark.stop()
        
        # Store results for downstream tasks
        kwargs['ti'].xcom_push(key='analysis_results', value=results)
        
        return f"Analysis completed for {analysis_date}: {total_trips} trips"
    
    except Exception as e:
        # If Spark session exists, stop it
        try:
            spark.stop()
        except:
            pass
        return f"Error analyzing data: {str(e)}"

# Generate summary report
def generate_report(**kwargs):
    ti = kwargs['ti']
    results = ti.xcom_pull(key='analysis_results', task_ids='analyze_taxi_data')
    analysis_date = ti.xcom_pull(key='analysis_date', task_ids='get_yesterday_file_path')
    
    # Handle case when results are None
    if results is None:
        error_message = "No analysis results found. The analysis task may have failed."
        print(error_message)
        
        # Create report filename for error report
        report_filename = f"taxi_analysis_pyspark_error_{analysis_date}.txt"
        report_path = os.path.join(OUTPUT_DIR, report_filename)
        
        # Write error report
        with open(report_path, 'w') as f:
            f.write(f"NYC Taxi Analysis Report (PySpark) for {analysis_date}\n")
            f.write("="*50 + "\n\n")
            f.write(f"ERROR: {error_message}\n")
        
        return f"Error report generated: {report_path}"
    
    # Create report filename
    report_filename = f"taxi_analysis_pyspark_{analysis_date}.txt"
    report_path = os.path.join(OUTPUT_DIR, report_filename)
    
    # Write report
    with open(report_path, 'w') as f:
        f.write(f"NYC Taxi Analysis Report (PySpark) for {analysis_date}\n")
        f.write("="*50 + "\n\n")
        f.write(f"Total trips: {results['total_trips']}\n")
        f.write(f"Total distance traveled: {results['total_distance']:.2f} miles\n")
        f.write(f"Average trip duration: {results['avg_duration']:.2f} minutes\n")
        f.write(f"Total revenue: ${results['total_revenue']:.2f}\n")
        f.write(f"Average revenue per trip: ${results['avg_revenue']:.2f}\n\n")
        
        f.write("Trips per hour:\n")
        for hour, count in sorted(results['trips_per_hour'].items()):
            f.write(f"  {hour}:00 - {count} trips\n")
    
    return f"Report generated: {report_path}"

# Visualize data
def create_visualizations(**kwargs):
    try:
        import matplotlib.pyplot as plt
        import seaborn as sns
        
        ti = kwargs['ti']
        results = ti.xcom_pull(key='analysis_results', task_ids='analyze_taxi_data')
        analysis_date = ti.xcom_pull(key='analysis_date', task_ids='get_yesterday_file_path')
        
        # Handle case when results are None
        if results is None:
            error_message = "No analysis results found. The analysis task may have failed."
            print(error_message)
            
            # Save error as JSON
            error_filename = f"taxi_analysis_pyspark_error_{analysis_date}.json"
            error_path = os.path.join(OUTPUT_DIR, error_filename)
            
            with open(error_path, 'w') as f:
                json.dump({"error": error_message, "date": analysis_date}, f, indent=2)
                
            return f"Visualization skipped: {error_message}"
        
        # Create visualization filename
        viz_filename = f"taxi_analysis_pyspark_{analysis_date}.png"
        viz_path = os.path.join(OUTPUT_DIR, viz_filename)
        
        # Create visualization
        plt.figure(figsize=(12, 6))
        
        # Plot trips per hour
        hours = sorted([int(h) for h in results['trips_per_hour'].keys()])
        counts = [results['trips_per_hour'][str(h)] for h in hours]
        
        plt.bar(hours, counts)
        plt.title(f"NYC Taxi Trips by Hour (PySpark) - {analysis_date}")
        plt.xlabel("Hour of Day")
        plt.ylabel("Number of Trips")
        plt.xticks(range(0, 24))
        plt.grid(axis='y', linestyle='--', alpha=0.7)
        
        # Save the figure
        plt.tight_layout()
        plt.savefig(viz_path)
        plt.close()
        
        return f"Visualization created: {viz_path}"
    except ImportError:
        # Handle missing matplotlib
        ti = kwargs['ti']
        results = ti.xcom_pull(key='analysis_results', task_ids='analyze_taxi_data')
        analysis_date = ti.xcom_pull(key='analysis_date', task_ids='get_yesterday_file_path')
        
        # Save data as JSON instead
        data_filename = f"taxi_analysis_pyspark_data_{analysis_date}.json"
        data_path = os.path.join(OUTPUT_DIR, data_filename)
        
        with open(data_path, 'w') as f:
            json.dump(results, f, indent=2)
            
        return f"Visualization skipped (matplotlib not available). Data saved as JSON: {data_path}"

# Send notification
def send_notification(**kwargs):
    ti = kwargs['ti']
    analysis_date = ti.xcom_pull(key='analysis_date', task_ids='get_yesterday_file_path')
    
    # In a real scenario, this would send an email or message
    # For this example, we'll just print a message
    message = f"Daily NYC Taxi analysis with PySpark for {analysis_date} is complete."
    print(message)
    
    return message

# Define the task dependencies
task_ensure_output_dir = PythonOperator(
    task_id='ensure_output_dir',
    python_callable=ensure_output_dir,
    dag=dag,
)

task_get_yesterday_file = PythonOperator(
    task_id='get_yesterday_file_path',
    python_callable=get_yesterday_file_path,
    dag=dag,
)

task_analyze_data = PythonOperator(
    task_id='analyze_taxi_data',
    python_callable=analyze_taxi_data,
    dag=dag,
)

task_generate_report = PythonOperator(
    task_id='generate_report',
    python_callable=generate_report,
    dag=dag,
)

task_create_viz = PythonOperator(
    task_id='create_visualizations',
    python_callable=create_visualizations,
    dag=dag,
)

task_send_notification = PythonOperator(
    task_id='send_notification',
    python_callable=send_notification,
    dag=dag,
)

# Set up the task dependencies
task_ensure_output_dir >> task_get_yesterday_file >> task_analyze_data
task_analyze_data >> task_generate_report >> task_send_notification
task_analyze_data >> task_create_viz >> task_send_notification 
