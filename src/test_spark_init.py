#!/usr/bin/env python
"""Diagnostic script to test Spark initialization."""

import os
import sys
import subprocess

print("=" * 60)
print("SPARK INITIALIZATION DIAGNOSTIC")
print("=" * 60)

# Check Java
print("\n1. Checking Java Installation...")
try:
    result = subprocess.run(["java", "-version"], capture_output=True, text=True)
    if result.returncode == 0:
        print("✓ Java is installed")
        print(f"  Output: {result.stderr.split()[2] if len(result.stderr.split()) > 2 else 'Java available'}")
    else:
        print("✗ Java not found")
        sys.exit(1)
except Exception as e:
    print(f"✗ Error checking Java: {e}")
    sys.exit(1)

# Check JAVA_HOME
print("\n2. Checking JAVA_HOME...")
java_home = os.environ.get("JAVA_HOME")
if java_home:
    print(f"✓ JAVA_HOME is set: {java_home}")
    if os.path.exists(java_home):
        print(f"  ✓ Directory exists")
    else:
        print(f"  ✗ Directory does not exist!")
else:
    print("✗ JAVA_HOME not set")

# Check Python version
print("\n3. Checking Python Version...")
print(f"✓ Python {sys.version.split()[0]}")

# Check PySpark
print("\n4. Checking PySpark...")
try:
    import pyspark
    print(f"✓ PySpark {pyspark.__version__} installed")
    from py4j.java_gateway import java_import
    print("✓ Py4J available")
except ImportError as e:
    print(f"✗ PySpark/Py4J not available: {e}")
    sys.exit(1)

# Try to initialize Spark
print("\n5. Attempting SparkSession Creation...")
try:
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .master("local[*]") \
        .appName("DiagnosticTest") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    print("✓ SparkSession created successfully!")
    
    # Test basic operation
    print("\n6. Testing Basic Spark Operation...")
    test_df = spark.createDataFrame([("test", 1)], ["col1", "col2"])
    test_df.show()
    print("✓ Basic Spark operation successful!")
    
    spark.stop()
    print("\n✓ All tests passed!")
    
except Exception as e:
    print(f"✗ Error creating SparkSession: {e}")
    import traceback
    print("\nFull traceback:")
    traceback.print_exc()
    sys.exit(1)

print("\n" + "=" * 60)
print("DIAGNOSTIC COMPLETE - Ready to run ETL job")
print("=" * 60)
