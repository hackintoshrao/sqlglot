import json
import pandas as pd
import sqlglot
from sqlglot.expressions import Join, Column, Table, EQ
from collections import Counter

def parse_schema_txt(file_path):
    """
    Parse the .txt schema into a dictionary structure.
    """
    schema = {}
    with open(file_path, 'r') as file:
        current_table = None
        for line in file:
            line = line.strip()
            if not line or line.startswith("--"):
                continue  # Skip empty lines or comments
            if line.startswith("CREATE TABLE"):
                current_table = line.split()[2].lower()
                schema[current_table] = []
            elif current_table and "(" not in line:
                column_info = line.split()
                column_name = column_info[0].lower()
                column_type = column_info[1]
                schema[current_table].append({"name": column_name, "type": column_type})
    return schema

def parse_schema_json(file_path):
    """
    Parse the .json schema into a dictionary structure, supporting list-based schemas.
    """
    with open(file_path, 'r') as file:
        schema = json.load(file)

    # If the schema is a list, transform it into a dictionary
    if isinstance(schema, list):
        normalized_schema = {
            table_info["table_name"].lower(): [
                {"name": col_name.lower(), "type": "unknown"}
                for col_name in table_info["column_names"]
            ]
            for table_info in schema
        }
    else:  # If the schema is already a dictionary
        normalized_schema = {
            table.lower(): [
                {"name": col["name"].lower(), "type": col["type"]}
                for col in cols
            ]
            for table, cols in schema.items()
        }

    return normalized_schema

def parse_queries_csv(file_path):
    """
    Load the CSV file containing SQL queries.
    """
    queries_df = pd.read_csv(file_path)
    print("Available Columns in CSV:", queries_df.columns)
    queries = queries_df['Original_Query'].tolist()  # Replace with the actual column name
    return queries

def validate_query(query, schema):
    """
    Validate that tables and columns in a query exist in the schema.
    """
    parsed = sqlglot.parse(query, error_level=None)
    invalid_tables = []
    invalid_columns = []
    joins = []

    # Alias mapping to resolve table aliases
    alias_mapping = {}

    for expression in parsed:
        # Extract tables
        for table in expression.find_all(Table):
            table_name = table.name.lower()
            alias = table.alias
            if alias:
                alias_mapping[alias] = table_name
            if table_name not in schema:
                invalid_tables.append(table_name)

        # Extract columns
        for column in expression.find_all(Column):
            table_name = alias_mapping.get(column.table, column.table)
            column_name = column.name.lower()

            if table_name and table_name.lower() not in schema:
                invalid_tables.append(table_name)
            elif table_name and column_name not in [col["name"] for col in schema.get(table_name.lower(), [])]:
                invalid_columns.append(f"{table_name.lower()}.{column_name}")

        # Extract joins
        for join in expression.find_all(Join):
            on_expression = join.args.get("on")
            if on_expression and isinstance(on_expression, EQ):
                left = on_expression.this
                right = on_expression.expression

                if isinstance(left, Column) and isinstance(right, Column):
                    left_table = alias_mapping.get(left.table, left.table).lower()
                    right_table = alias_mapping.get(right.table, right.table).lower()

                    # Check join validity
                    if left_table not in schema or right_table not in schema:
                        invalid_tables.extend([left_table, right_table])
                    if left.name.lower() not in [col["name"] for col in schema.get(left_table, [])]:
                        invalid_columns.append(f"{left_table}.{left.name}")
                    if right.name.lower() not in [col["name"] for col in schema.get(right_table, [])]:
                        invalid_columns.append(f"{right_table}.{right.name}")

                    # Collect join details
                    joins.append({
                        "left_table": left_table,
                        "left_column": left.name,
                        "right_table": right_table,
                        "right_column": right.name,
                    })

    return {
        "invalid_tables": list(set(invalid_tables)),
        "invalid_columns": list(set(invalid_columns)),
        "joins": joins
    }

def analyze_queries(queries, schema):
    """
    Analyze a list of queries for validation and components.
    """
    results = []
    valid_queries = 0
    invalid_queries = 0
    table_usage = Counter()
    column_usage = Counter()

    for query in queries:
        result = validate_query(query, schema)
        if not result["invalid_tables"] and not result["invalid_columns"]:
            valid_queries += 1
        else:
            invalid_queries += 1

        # Update table and column usage statistics
        for table in set(result["invalid_tables"]):
            table_usage.update([table])

        for column in set(result["invalid_columns"]):
            column_usage.update([column])

        for join in result["joins"]:
            table_usage.update([join["left_table"], join["right_table"]])
            column_usage.update([
                f"{join['left_table']}.{join['left_column']}",
                f"{join['right_table']}.{join['right_column']}"
            ])

        results.append({
            "query": query,
            "invalid_tables": result["invalid_tables"],
            "invalid_columns": result["invalid_columns"],
            "joins": result["joins"]
        })

    return results, valid_queries, invalid_queries, table_usage, column_usage

def display_statistics(valid_queries, invalid_queries, table_usage, column_usage):
    """
    Display statistical results from the analysis.
    """
    print("\n--- Query Analysis Statistics ---")
    print(f"Total Queries: {valid_queries + invalid_queries}")
    print(f"Valid Queries: {valid_queries}")
    print(f"Invalid Queries: {invalid_queries}")
    print("\nMost Used Tables:")
    for table, count in table_usage.most_common(5):
        print(f"  {table}: {count} times")

    print("\nMost Used Columns:")
    for column, count in column_usage.most_common(5):
        print(f"  {column}: {count} times")

if __name__ == "__main__":
    # File paths
    txt_schema_path = "/Users/prakalp/Downloads/tpcds_1000_delta_schema.txt"
    json_schema_path = "/Users/prakalp/Downloads/tpcds_1000_delta_transformed_schema.json"
    csv_path = "/Users/prakalp/Downloads/processed_results (17).csv"

    # Parse schema and queries
    txt_schema = parse_schema_txt(txt_schema_path)
    json_schema = parse_schema_json(json_schema_path)
    queries = parse_queries_csv(csv_path)

    # Analyze queries
    analysis_results, valid_queries, invalid_queries, table_usage, column_usage = analyze_queries(queries, json_schema)

    # Display results for a subset of queries
    for res in analysis_results[:5]:
        print(f"Query: {res['query']}")
        print(f"Invalid Tables: {res['invalid_tables']}")
        print(f"Invalid Columns: {res['invalid_columns']}")
        print(f"Joins: {res['joins']}")
        print("-" * 50)

    # Display overall statistics
    display_statistics(valid_queries, invalid_queries, table_usage, column_usage)
