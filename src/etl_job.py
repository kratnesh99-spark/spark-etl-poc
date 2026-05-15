import os
import json
import xml.etree.ElementTree as ET
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def to_spark_uri(path: str) -> str:
    return "file:///" + os.path.abspath(path).replace("\\", "/")

def detect_row_tag(xml_file: str):
    tree = ET.parse(xml_file)
    root = tree.getroot()
    children = [child.tag for child in root]
    return max(set(children), key=children.count)

def convert_xml_to_json(xml_file: str, json_file: str, row_tag: str):
    tree = ET.parse(xml_file)
    root = tree.getroot()

    records = []
    for elem in root.findall(f".//{row_tag}"):
        record = {}
        record.update({k.upper(): v for k, v in elem.attrib.items()})
        for child in elem:
            record[child.tag.upper()] = child.text
        records.append(record)

    with open(json_file, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)

def align_with_oracle_schema(df, spark, db_config, table_name):
    # Read empty table schema from Oracle
    oracle_df = spark.read \
        .format("jdbc") \
        .option("url", db_config["url"]) \
        .option("dbtable", table_name.upper()) \
        .option("user", db_config["user"]) \
        .option("password", db_config["password"]) \
        .option("driver", db_config["driver"]) \
        .load().limit(0)  # only schema

    oracle_cols = [c.upper() for c in oracle_df.columns]
    df_cols = [c.upper() for c in df.columns]

    # Rename if mismatch (simple heuristic: ID → PRODUCTID, etc.)
    rename_map = {}
    for colname in df_cols:
        if colname not in oracle_cols:
            # try to match by suffix/prefix
            for ocol in oracle_cols:
                if ocol.endswith(colname) or ocol.startswith(colname):
                    rename_map[colname] = ocol
                    break

    for old, new in rename_map.items():
        df = df.withColumnRenamed(old, new)

    # Cast numeric fields if Oracle expects NUMBER
    for field in oracle_df.schema.fields:
        if field.dataType.typeName() in ["decimal", "double", "integer", "long"]:
            df = df.withColumn(field.name, col(field.name).cast("double"))

    return df

def process_mapping(spark, db_config, xml_file, table_name):
    row_tag = detect_row_tag(xml_file)
    json_file = os.path.splitext(xml_file)[0] + ".json"
    convert_xml_to_json(xml_file, json_file, row_tag)

    with open(json_file, "r", encoding="utf-8") as f:
        first_char = f.read(1)

    if first_char == "[":
        df = spark.read.option("multiline", "true").json(to_spark_uri(json_file))
    else:
        df = spark.read.json(to_spark_uri(json_file))

    # Align with Oracle schema
    df = align_with_oracle_schema(df, spark, db_config, table_name)

    df.printSchema()
    df.show(truncate=False)

    # Write to Oracle
    df.write \
      .format("jdbc") \
      .option("url", db_config["url"]) \
      .option("dbtable", table_name.upper()) \
      .option("user", db_config["user"]) \
      .option("password", db_config["password"]) \
      .option("driver", db_config["driver"]) \
      .mode("append") \
      .save()

def run_etl(config_file: str):
    with open(config_file, "r", encoding="utf-8") as f:
        config = json.load(f)

    db_config = config["db"]
    mappings = config["mappings"]

    spark = SparkSession.builder.appName("Generic_ETL").getOrCreate()

    for mapping in mappings:
        xml_file = mapping["xml_file"]
        table_name = mapping["table"]
        print(f"Processing {xml_file} → {table_name}")
        process_mapping(spark, db_config, xml_file, table_name)

if __name__ == "__main__":
    import sys
    if len(sys.argv) != 2:
        print("Usage: python etl_job.py <etl_config.json>")
        sys.exit(1)

    config_file = sys.argv[1]
    run_etl(config_file)
