# PySpark Big Data Processing Showcase

This repository serves as a comprehensive demonstration of advanced PySpark capabilities across multiple domains of big data processing, including recommendation systems, streaming analytics, machine learning, and workflow automation. The projects showcase proficiency in distributed computing, real-time data processing, and scalable analytics solutions using Apache Spark.

## Project Overview

This collection represents work from various Big Data Processing assignments, unified by the common thread of PySpark expertise. Each component demonstrates different aspects of the Spark ecosystem, from MLlib machine learning to Structured Streaming for real-time analytics.

---

## 🎯 Recommendation Systems

**Location**: `recommendations/recommendations_system.ipynb`

This comprehensive implementation showcases three distinct recommendation system approaches using PySpark's distributed computing capabilities on The Movies Dataset from Kaggle, containing over 45,000 movies with rich metadata.

### Content-Based Recommendation System

The content-based approach leverages item profiles constructed from movie metadata including genres, cast, and crew information. The implementation demonstrates sophisticated feature engineering using PySpark's ML pipeline:

**Technical Implementation**:
- **Data Processing**: Utilizes PySpark's `explode` function to transform nested arrays of genres, cast, and crew into individual rows, enabling efficient processing of complex data structures
- **Feature Vectorization**: Employs Spark MLlib's `CountVectorizer` with `minDF=1.0` to create sparse count vectors for genres, crew roles (Director, Screenplay, Writer, Original Music Composer, Cinematography), and top 5 billed actors
- **Vector Assembly**: Combines multiple sparse vectors using `VectorAssembler` to create high-dimensional feature representations
- **Optimization**: Implements custom UDF `clean_sparse` to remove explicit zero entries from SparseVectors, reducing memory footprint and improving computation speed
- **Similarity Computation**: Utilizes cosine distance with broadcasting for efficient distributed similarity calculations

The system generates recommendations for specific movie IDs (238, 123025, 429, 24, 120) by computing cosine distances between target movies and the entire catalog, demonstrating excellent scalability for large datasets.

### User-Based Collaborative Filtering

This approach constructs user profiles from explicit ratings, showcasing advanced data aggregation and distributed computing techniques:

**Technical Architecture**:
- **Profile Construction**: Normalizes user ratings by subtracting individual user averages, then aggregates normalized ratings weighted by movie features
- **Distributed Aggregation**: Leverages RDD operations with `reduceByKey` and custom `add_sparse_vectors` function for efficient parallel processing of user preference vectors
- **Memory Optimization**: Uses broadcast variables for target user profiles to minimize network overhead during similarity computations
- **Data Integration**: Implements complex joins between ratings, movies, and links datasets to resolve ID mappings between different data sources

The system generates personalized recommendations for users (101, 125, 132, 155, 1) by finding movies with highest similarity to user preference vectors.

### Collaborative User-Based Recommendations

Extends the user-based approach by identifying similar users and aggregating their preferences:

**Methodology**:
- **User Similarity**: Computes cosine similarity between user profiles to identify the top 5 most similar users
- **Preference Aggregation**: Combines top-rated movies from similar users to generate diverse recommendation sets
- **Scalable Architecture**: Utilizes Spark's distributed computing to handle user similarity computations across large user bases

### ALS Collaborative Filtering

Implements Alternating Least Squares using Spark MLlib for matrix factorization-based recommendations:

**Advanced Features**:
- **Hyperparameter Tuning**: Employs `CrossValidator` with `ParamGridBuilder` to optimize rank (10, 50, 100), iterations (5, 10), and regularization parameters (0.01, 0.1)
- **Model Evaluation**: Uses `RegressionEvaluator` with RMSE metric for performance assessment, achieving 0.90 RMSE on test data
- **Cold Start Handling**: Implements `coldStartStrategy="drop"` to handle users/items not seen during training
- **Scalable Predictions**: Generates recommendations for multiple users simultaneously using `recommendForUserSubset`

The implementation demonstrates sophisticated model selection techniques and achieves strong predictive performance with R² scores around 0.34-0.41 across different approaches.

---

## 🌊 Real-Time Streaming Analytics

**Location**: `kafka/` directory

This collection demonstrates advanced Spark Structured Streaming capabilities for real-time analytics on news event data, showcasing different windowing strategies and streaming aggregation patterns.

### Query 1: Top Finance Countries Analysis
**File**: `kafka/query1.py`

Implements real-time analysis of finance category access patterns across geographic regions:

**Technical Implementation**:
- **Streaming Source**: Connects to Kafka broker at `172.31.2.15:9094` consuming from `news_events` topic
- **Schema Definition**: Defines structured schema for JSON parsing with fields including user_id, article_id, timestamp, category, location, device_type, and session_id
- **Watermarking**: Implements 15-minute watermark for handling late-arriving data in streaming environment
- **Windowed Aggregation**: Uses tumbling windows (15 minutes) to group finance category accesses by country
- **Real-time Ranking**: Maintains top 10 countries by access count with automatic updates

### Query 2: Device Usage Trends
**File**: `kafka/query2.py`

Monitors real-time device type distribution patterns:

**Streaming Architecture**:
- **Micro-batching**: Implements 1-minute windows for fine-grained device usage tracking
- **Multi-dimensional Analysis**: Groups by both time window and device type for trend analysis
- **Complete Output Mode**: Maintains complete state for comprehensive device usage patterns
- **Temporal Ordering**: Orders results by time and access count for clear trend visualization

### Query 3: Active Session Monitoring
**File**: `kafka/query3.py`

Tracks concurrent user sessions across geographic regions:

**Advanced Streaming Features**:
- **Approximate Aggregation**: Uses `approx_count_distinct` for memory-efficient session counting in streaming context
- **5-minute Windows**: Balances accuracy with resource utilization for session tracking
- **Geographic Distribution**: Provides real-time insights into user activity patterns by location
- **Watermark Management**: Implements appropriate watermarking for session boundary detection

### Query 4: Breaking News Detection
**File**: `kafka/query4.py`

Implements spike detection for viral content identification:

**Anomaly Detection System**:
- **Threshold-based Detection**: Identifies articles with >250 views in 10-minute windows
- **Multi-attribute Analysis**: Includes category information for context-aware alerting
- **Temporal Aggregation**: Uses 10-minute tumbling windows for spike detection
- **Real-time Alerting**: Provides immediate notification of trending content

### Query 5: Suspicious Behavior Detection
**File**: `kafka/query5.py`

Implements real-time fraud detection for bot-like behavior:

**Security Analytics**:
- **Behavioral Analysis**: Detects users clicking >20 articles within 1-minute windows
- **Multi-dimensional Context**: Includes location and device type for comprehensive behavior profiling
- **Real-time Processing**: Provides immediate detection of suspicious activity patterns
- **Approximate Distinct Counting**: Uses `approx_count_distinct` for efficient article counting per user

All streaming queries demonstrate production-ready patterns including proper error handling, schema evolution support, and efficient resource utilization through appropriate watermarking and output modes.

---

## 📊 Advanced Analytics: Holiday Impact Analysis

**Location**: `analytical_queries/analytical_queries.ipynb`  
**Collaborators**: Zaloa Fernandez, Mateo Perez

This comprehensive analytical study examines the impact of Christmas holidays on NYC taxi usage patterns using sophisticated PySpark analytics techniques on the December 2024 Yellow Taxi dataset.

### Query 1: Location Popularity Shifts

Analyzes changes in drop-off location preferences during holiday periods:

**Methodology**:
- **Temporal Segmentation**: Divides December into first two weeks (Dec 1-14) vs. holiday period (Dec 15-31)
- **Distributed Aggregation**: Uses PySpark's `groupBy` and `agg` functions for efficient location-based counting
- **Percentage Change Analysis**: Implements join operations to calculate percentage changes in drop-off patterns
- **Statistical Significance**: Identifies locations with substantial changes in usage patterns

**Key Findings**: Location IDs 236, 237, and 161 maintain dominance but show decreased activity during holidays, while locations 184, 187, and 119 experience 70-90% increases, indicating emerging holiday destinations.

### Query 2: Tipping Behavior During Holidays

Examines tip amount variations around key holiday dates:

**Advanced Analytics**:
- **Feature Engineering**: Creates tip percentage calculations and temporal features (hour, date)
- **Multi-level Aggregation**: Analyzes daily, hourly, and holiday-specific patterns
- **Statistical Visualization**: Implements matplotlib and seaborn for comprehensive data visualization
- **Comparative Analysis**: Contrasts Christmas Eve, Christmas Day, New Year's Eve against normal days

**Insights**: Average tips decrease from $3.19 to $2.71 on Christmas Eve and from $3.43 to $2.86 on New Year's Eve, indicating reduced tipping during major holidays despite increased ride volume.

### Query 3: Time-Based Demand Patterns

Analyzes trip distribution across different time periods:

**Time Series Analysis**:
- **Custom UDF Implementation**: Creates `hour_classification` UDF for period categorization
- **Multi-period Comparison**: Analyzes Morning (5am-12pm), Afternoon (12pm-5pm), Evening (5pm-9pm), Night (9pm-5am)
- **Demand-Tip Correlation**: Examines relationship between ride volume and tipping patterns

**Results**: Afternoon shows highest average tips ($3.63) and ride volume (1.1M trips), while morning shows lowest tips ($3.25) but maintains consistent tip percentages around 13.5%.

### Query 4: Group Ride Analysis

Investigates multi-passenger trip patterns:

**Behavioral Analytics**:
- **Boolean Feature Engineering**: Creates `is_group_ride` indicator for rides with >1 passenger
- **Temporal Pattern Analysis**: Examines group ride frequency across time periods and weekdays
- **Social Behavior Modeling**: Analyzes correlation between group rides and social activity periods

**Findings**: Group rides peak during evenings (22.59%) and weekends (26.08%), with significantly lower rates during morning commute hours (16.06%).

### Query 5: Holiday Anomaly Detection

Implements statistical anomaly detection for holiday period analysis:

**Statistical Methods**:
- **Z-score Calculation**: Computes standardized deviations from baseline patterns
- **Baseline Establishment**: Uses normal weekday patterns as statistical baseline
- **Anomaly Identification**: Flags deviations >2 standard deviations as significant
- **Temporal Context**: Provides day-of-week and hourly context for anomalies

**Significant Anomalies**: Christmas Day shows extreme negative z-scores (up to -30,578) during typical peak hours, indicating 90% reduction in normal taxi activity.

### Query 6: Route Pattern Analysis

Examines pickup-dropoff zone pair changes during Christmas week:

**Network Analysis**:
- **Pair-wise Analysis**: Creates comprehensive pickup-dropoff zone combinations
- **Temporal Comparison**: Contrasts Christmas week (Dec 24-30) against normal December days
- **Geographic Intelligence**: Integrates taxi zone lookup data for meaningful location names
- **Volume-Fare Correlation**: Analyzes relationship between route popularity and pricing

**Insights**: While top route pairs remain consistent (zones 237↔236 dominate), Christmas week shows 88% reduction in volume but emergence of airport-related routes with higher fares ($35.38 average).

This analytical framework demonstrates sophisticated use of PySpark for temporal analysis, statistical anomaly detection, and behavioral pattern recognition in large-scale transportation datasets.

---

## 🤖 Machine Learning with Spark MLlib

**Location**: `ml/machine_learning.ipynb`  
**Collaborators**: Zaloa Fernandez, Mateo Perez

This comprehensive machine learning implementation demonstrates advanced Spark MLlib capabilities for tip amount prediction using NYC Yellow Taxi data, showcasing the full ML pipeline from data preprocessing to model evaluation.

### Data Engineering and Feature Preparation

**Advanced Data Cleaning**:
- **Null Handling**: Implements comprehensive null value detection and removal across critical features
- **Outlier Detection**: Filters invalid data points with negative values in fare_amount and trip_distance
- **Feature Engineering**: Creates derived features including trip_duration (calculated from pickup/dropoff timestamps), pickup_hour extraction, and day_of_week encoding
- **Categorical Optimization**: Groups rare passenger count values (6-9) into single category to address class imbalance

**Feature Transformation Pipeline**:
- **String Indexing**: Applies `StringIndexer` to convert categorical location IDs and temporal features into numerical indices
- **One-Hot Encoding**: Implements `OneHotEncoder` for categorical variables while preserving ordinality where appropriate
- **Vector Assembly**: Uses `VectorAssembler` to combine multiple feature vectors into single feature column for ML algorithms
- **Dimensionality Management**: Handles high-dimensional sparse vectors from location encoding (265+ unique zones)

### Model Implementation and Evaluation

**Linear Regression Baseline**:
- **Hyperparameter Tuning**: Implements `ParamGridBuilder` with regularization parameters (0.01, 0.1, 0.5), elastic net mixing (0.0, 0.5, 1.0), and iteration counts (50, 100)
- **Cross-Validation**: Uses 3-fold `CrossValidator` with MAE metric for robust model selection
- **Performance**: Achieves R² = 0.34, MAE = 2.15, demonstrating reasonable baseline performance for interpretable model

**Decision Tree Regressor**:
- **Tree Optimization**: Tunes maxDepth (5, 10, 15) and maxBins (32, 64) parameters for optimal tree structure
- **Non-linear Modeling**: Captures feature interactions and non-linear relationships in tip patterns
- **Improved Performance**: Achieves R² = 0.39, MAE = 2.03, showing better pattern recognition than linear model

**Random Forest Ensemble**:
- **Ensemble Configuration**: Optimizes number of trees (10, 20) and maximum depth (5, 10) for bias-variance balance
- **Overfitting Prevention**: Leverages ensemble averaging to reduce overfitting while maintaining predictive power
- **Consistent Performance**: Achieves similar performance to Decision Tree (R² = 0.39, MAE = 2.04) with improved stability

**Gradient-Boosted Trees (Best Performer)**:
- **Sequential Learning**: Implements iterative error correction with maxDepth (5, 7), maxIter (50, 100), and stepSize (0.1, 0.2) tuning
- **Advanced Optimization**: Uses gradient boosting for incremental model improvement
- **Superior Performance**: Achieves best results with R² = 0.41, MAE = 1.96, RMSE = 3.18, demonstrating highest accuracy

### Advanced MLlib Features Demonstrated

**Pipeline Architecture**:
- **End-to-End Automation**: Implements complete ML pipeline from raw data to predictions
- **Reproducibility**: Uses fixed random seeds (42) throughout for consistent results
- **Scalability**: Handles large datasets through distributed computing and sampling strategies

**Model Evaluation Framework**:
- **Multiple Metrics**: Evaluates models using MAE, RMSE, MSE, and R² for comprehensive performance assessment
- **Train-Validation-Test Split**: Implements proper data splitting (80-20) with stratified sampling
- **Cross-Validation**: Uses k-fold validation for robust hyperparameter selection

**Production Considerations**:
- **Memory Management**: Implements data sampling (20%) to manage computational resources
- **Parallel Processing**: Leverages Spark's distributed computing for model training acceleration
- **Model Persistence**: Demonstrates model saving and loading capabilities for deployment

### Business Impact and Insights

The machine learning implementation provides practical insights for taxi industry applications:

**Predictive Accuracy**: The best model (GBT) predicts tips within $1.96 average error, providing valuable fare estimation capabilities for both drivers and passengers.

**Feature Importance**: Analysis reveals that trip characteristics (distance, duration, location) and temporal factors (hour, day of week) are primary determinants of tipping behavior.

**Scalability Demonstration**: The implementation showcases Spark MLlib's ability to handle large-scale datasets while maintaining reasonable training times and memory usage.

This comprehensive ML implementation demonstrates production-ready machine learning workflows using Spark MLlib, from sophisticated feature engineering to advanced ensemble methods, providing a solid foundation for real-world predictive analytics applications.

---

## ⚙️ Workflow Automation with Apache Airflow

**Location**: `Airflow/setup/dags/taxis_nyc.py`

This production-ready Apache Airflow DAG demonstrates enterprise-level workflow automation for daily taxi analytics using PySpark, showcasing best practices for data pipeline orchestration, error handling, and monitoring.

### DAG Architecture and Configuration

**Enterprise DAG Setup**:
- **Scheduling**: Configured for daily execution at 2:00 AM (`schedule='0 2 * * *'`) to process previous day's data during off-peak hours
- **Reliability**: Implements comprehensive retry logic with 5-minute delays and proper failure handling
- **Maintainability**: Uses clear task naming, comprehensive documentation, and modular function design
- **Resource Management**: Configures appropriate memory settings (2GB driver memory) for PySpark operations

**Data Management Strategy**:
- **Directory Structure**: Maintains organized data directories with proper permissions (`/opt/airflow/data`)
- **Output Organization**: Creates timestamped output files for analytics results, reports, and visualizations
- **File Handling**: Implements robust file path generation and validation logic

### Task Implementation and Dependencies

**Task 1: Environment Preparation** (`ensure_output_dir`)
- **Directory Management**: Creates necessary output directories with proper error handling
- **Permission Validation**: Ensures Airflow has write access to required directories
- **Idempotent Operations**: Uses `makedirs(exist_ok=True)` for safe directory creation

**Task 2: Date Processing** (`get_yesterday_file_path`)
- **Temporal Logic**: Implements sophisticated date handling using Airflow's logical_date concepts
- **Backward Compatibility**: Handles both Airflow 2.x logical_date and legacy execution_date
- **XCom Integration**: Stores file paths and analysis dates for downstream task consumption
- **Fallback Mechanisms**: Provides robust date handling with multiple fallback strategies

**Task 3: PySpark Analytics** (`analyze_taxi_data`)
- **Spark Session Management**: Properly initializes and terminates Spark sessions with appropriate configurations
- **Data Processing Pipeline**: Implements comprehensive taxi data analysis including:
  - Trip volume analysis with hourly breakdowns
  - Revenue calculations (total and per-trip averages)
  - Distance and duration analytics
  - Geographic analysis of pickup/dropoff zones
- **Error Handling**: Comprehensive exception handling with proper Spark session cleanup
- **Data Serialization**: Converts Spark DataFrames to JSON-serializable formats for XCom storage

**Task 4: Report Generation** (`generate_report`)
- **Formatted Output**: Creates professional text reports with structured formatting
- **Data Visualization**: Presents analytics results in human-readable format
- **Error Recovery**: Handles missing data scenarios with informative error reports
- **File Management**: Implements timestamped file naming for historical tracking

**Task 5: Visualization Creation** (`create_visualizations`)
- **Chart Generation**: Creates publication-quality matplotlib visualizations
- **Library Management**: Handles optional dependencies with graceful degradation
- **Multiple Output Formats**: Supports both PNG images and JSON data exports
- **Error Resilience**: Provides alternative outputs when visualization libraries unavailable

**Task 6: Notification System** (`send_notification`)
- **Status Reporting**: Implements completion notifications for monitoring
- **Extensibility**: Designed for easy integration with email, Slack, or other notification systems
- **Audit Trail**: Provides clear completion status for operational monitoring

### Advanced Airflow Features Demonstrated

**XCom Communication**:
- **Inter-task Data Sharing**: Sophisticated use of XCom for passing complex data structures between tasks
- **Key-Value Organization**: Organized XCom keys for clear data flow tracking
- **Error State Handling**: Proper null checking and error state propagation

**Task Dependencies and Parallelization**:
- **Optimized DAG Structure**: Implements parallel execution where possible (report generation and visualization creation)
- **Dependency Management**: Clear task dependencies ensuring proper execution order
- **Resource Efficiency**: Balances parallel execution with resource constraints

**Production Readiness Features**:
- **Monitoring Integration**: Comprehensive logging and status reporting for operational visibility
- **Error Recovery**: Robust error handling with informative failure messages
- **Scalability**: Designed for easy scaling and modification for different data volumes
- **Maintainability**: Clean code structure with clear separation of concerns

### Operational Excellence

**Data Quality Assurance**:
- **Input Validation**: Verifies data file existence and format before processing
- **Output Validation**: Ensures successful completion of all analysis steps
- **Error Reporting**: Detailed error messages for troubleshooting and monitoring

**Performance Optimization**:
- **Memory Management**: Appropriate Spark configuration for available resources
- **Processing Efficiency**: Optimized Spark operations for large dataset handling
- **Resource Cleanup**: Proper cleanup of Spark sessions and temporary resources

**Business Value**:
- **Automated Insights**: Daily generation of taxi industry analytics without manual intervention
- **Historical Tracking**: Maintains historical record of daily performance metrics
- **Operational Intelligence**: Provides consistent, reliable data for business decision-making

This Airflow implementation demonstrates enterprise-grade data pipeline development, showcasing sophisticated workflow orchestration, error handling, and monitoring capabilities essential for production data engineering environments.

---

## 🛠️ Technical Implementation Highlights

### Distributed Computing Mastery
- **Spark Optimization**: Demonstrates advanced Spark configuration, memory management, and performance tuning across all projects
- **RDD and DataFrame APIs**: Showcases expertise in both low-level RDD operations and high-level DataFrame transformations
- **Broadcast Variables**: Efficient use of broadcast variables for large-scale similarity computations and lookup tables

### Streaming Analytics Excellence
- **Watermarking**: Sophisticated watermark strategies for handling late-arriving data in streaming scenarios
- **Window Operations**: Multiple windowing strategies (tumbling, sliding) for different analytical requirements
- **State Management**: Proper state management in streaming applications with memory-efficient aggregations

### Machine Learning Pipeline Design
- **Feature Engineering**: Advanced feature transformation pipelines with proper categorical encoding and vectorization
- **Model Selection**: Comprehensive hyperparameter tuning using cross-validation and grid search
- **Ensemble Methods**: Implementation of multiple ensemble techniques (Random Forest, Gradient Boosting)

### Production Data Pipeline Development
- **Workflow Orchestration**: Enterprise-grade Airflow DAG design with proper error handling and monitoring
- **Data Quality**: Comprehensive data validation, cleaning, and quality assurance procedures
- **Scalability**: Designs that scale from development to production environments

## 📈 Performance and Scalability

All implementations demonstrate production-ready scalability:
- **Large Dataset Processing**: Efficient handling of multi-gigabyte datasets with optimized Spark configurations
- **Memory Management**: Proper memory allocation and garbage collection optimization
- **Parallel Processing**: Effective use of Spark's distributed computing capabilities
- **Resource Optimization**: Intelligent resource allocation for different workload types

## 🔧 Technology Stack

- **Apache Spark 3.5+**: Core distributed computing framework
- **PySpark**: Python API for Spark with extensive use of SQL, MLlib, and Streaming
- **Apache Kafka**: Real-time data streaming platform
- **Apache Airflow**: Workflow orchestration and scheduling
- **Python Data Science Stack**: NumPy, Pandas, Matplotlib, Seaborn for analysis and visualization
- **Jupyter Notebooks**: Interactive development and documentation

## 📊 Dataset Information

- **NYC Yellow Taxi Data**: December 2024 trip records with comprehensive trip, fare, and location information
- **Movie Database**: 45,000+ movies with rich metadata including cast, crew, and genre information
- **Streaming News Events**: Real-time JSON data with user interactions, device information, and geographic data

---

This repository represents a comprehensive demonstration of modern big data processing capabilities using the Apache Spark ecosystem, showcasing the ability to handle diverse data processing challenges from real-time analytics to complex machine learning workflows, all implemented with production-ready code quality and scalability considerations.
