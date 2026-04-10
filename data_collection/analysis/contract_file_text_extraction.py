# Databricks notebook source
!pip install fitz docx 

# COMMAND ----------

# MAGIC %pip install python-docx PyMuPDF --quiet
# MAGIC

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    udf, col, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, ArrayType
)
import hashlib

# COMMAND ----------

CATALOG = "prd_mega"
SCHEMA = "sprocu92"
TABLE_NAME = "extracted_contracts"
VOLUME_PATH = "/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files_unpacked"

# Full table reference
FULL_TABLE_NAME = f"{CATALOG}.{SCHEMA}.{TABLE_NAME}"

# Spark tuning — adjust based on cluster size and file count
MAX_FILES_PER_PARTITION = 50  # fewer = more parallelism, more overhead
SHUFFLE_PARTITIONS = 200

spark.conf.set("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)


# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {FULL_TABLE_NAME} (
        contract_id STRING COMMENT 'Contract ID from folder name',
        file_id STRING COMMENT 'SHA-256 hash of path+size for deduplication',
        filename STRING COMMENT 'Original filename',
        file_type STRING COMMENT 'docx or pdf',
        file_path STRING COMMENT 'Source volume path',
        file_size LONG COMMENT 'File size in bytes',
        full_text STRING COMMENT 'Entire extracted text',
        sections ARRAY<STRING> COMMENT 'Text split by detected section breaks',
        page_count INT COMMENT 'Number of pages (pdf) or sections (docx)',
        char_count INT COMMENT 'Total character count of extracted text',
        extraction_status STRING COMMENT 'success or error',
        error_message STRING COMMENT 'Error details if extraction failed',
        extracted_at TIMESTAMP COMMENT 'When extraction ran'
    )
    USING DELTA
    COMMENT 'Extracted text from contract files for downstream LLM analysis'
""")



# COMMAND ----------

import pymupdf
from docx import Document
from io import BytesIO
# Return schema for the extraction UDF
extraction_schema = StructType([
    StructField("full_text", StringType(), True),
    StructField("sections", ArrayType(StringType()), True),
    StructField("page_count", IntegerType(), True),
    StructField("char_count", IntegerType(), True),
    StructField("extraction_status", StringType(), False),
    StructField("error_message", StringType(), True),
])


def _extract_pdf(content: bytes) -> dict:
    """Extract text from a PDF file, page by page."""
    doc = pymupdf.open(stream=content, filetype="pdf")
    sections = []
    for page in doc:
        text = page.get_text("text")
        if text.strip():
            sections.append(text.strip())
    doc.close()

    full_text = "\n\n".join(sections)
    return {
        "full_text": full_text,
        "sections": sections,
        "page_count": len(sections),
        "char_count": len(full_text),
        "extraction_status": "success",
        "error_message": None,
    }


def _extract_docx(content: bytes) -> dict:
    """Extract text from a docx file, splitting on headings as sections."""
    doc = Document(BytesIO(content))

    sections = []
    current_section_lines = []

    for para in doc.paragraphs:
        # Split on heading styles to create logical sections
        if para.style and para.style.name and para.style.name.startswith("Heading"):
            if current_section_lines:
                sections.append("\n".join(current_section_lines))
                current_section_lines = []
        if para.text.strip():
            current_section_lines.append(para.text.strip())

    # Don't forget the last section
    if current_section_lines:
        sections.append("\n".join(current_section_lines))

    # Also extract text from tables (contracts love hiding clauses in tables)
    for table in doc.tables:
        table_text_parts = []
        for row in table.rows:
            row_text = " | ".join(cell.text.strip() for cell in row.cells if cell.text.strip())
            if row_text:
                table_text_parts.append(row_text)
        if table_text_parts:
            sections.append("[TABLE]\n" + "\n".join(table_text_parts))

    full_text = "\n\n".join(sections)
    return {
        "full_text": full_text,
        "sections": sections,
        "page_count": len(sections),
        "char_count": len(full_text),
        "extraction_status": "success",
        "error_message": None,
    }


@udf(returnType=extraction_schema)
def extract_text_from_path(file_path: str, file_type: str):
    """Spark UDF: read a single file from the volume path and extract text.
    Each worker reads one file at a time — no bulk loading into memory."""
    import pymupdf
    from docx import Document
    from io import BytesIO

    try:
        # Volume paths are accessible as local filesystem paths on workers
        # Convert dbfs:/Volumes/... to /Volumes/... for local file read
        local_path = file_path.replace("dbfs:", "")

        with open(local_path, "rb") as f:
            content = f.read()

        if file_type == "pdf":
            return _extract_pdf(content)
        elif file_type == "docx":
            return _extract_docx(content)
        else:
            return {
                "full_text": None,
                "sections": None,
                "page_count": None,
                "char_count": None,
                "extraction_status": "error",
                "error_message": f"Unsupported file type: {file_type}",
            }
    except Exception as e:
        return {
            "full_text": None,
            "sections": None,
            "page_count": None,
            "char_count": None,
            "extraction_status": "error",
            "error_message": f"{type(e).__name__}: {str(e)[:500]}",
        }


# COMMAND ----------

import hashlib
def list_contract_files(volume_path: str) -> list:
    """Recursively list all files under contract_id subfolders.
    Uses dbutils.fs.ls which only reads metadata, not file content."""
    file_records = []
    # First level: contract_id folders
    for contract_folder in dbutils.fs.ls(volume_path):
        if not contract_folder.isDir():
            continue
        contract_id = contract_folder.name.rstrip("/")
        # Second level: files inside each contract folder
        try:
            for f in dbutils.fs.ls(contract_folder.path):
                if f.isDir():
                    continue
                filename = f.name
                ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
                if ext in ("pdf", "docx"):
                    file_records.append({
                        "contract_id": contract_id,
                        "filename": filename,
                        "file_type": ext,
                        "file_path": f.path,
                        "file_size": f.size,
                        # Use path + size as a lightweight dedup key
                        # (avoids reading file content just for hashing)
                        "file_id": hashlib.sha256(
                            f"{f.path}:{f.size}".encode()
                        ).hexdigest(),
                    })
        except Exception as e:
            print(f"Warning: could not list files in {contract_folder.path}: {e}")
    return file_records

file_list = list_contract_files(VOLUME_PATH)
print(f"Found {len(file_list)} supported files across contract folders")

# COMMAND ----------

from pyspark.sql import Row
supported_files = spark.createDataFrame([Row(**r) for r in file_list])

# COMMAND ----------

# Check which files are already in the Delta table (deduplicate by file_id)
# Cache + count once to avoid repeated volume scans
try:
    existing_ids = spark.read.table(FULL_TABLE_NAME).select("file_id")
    new_files = supported_files.join(existing_ids, on="file_id", how="left_anti")
except Exception:
    # Table is empty or doesn't exist yet
    new_files = supported_files

# Persist to avoid re-scanning the volume on every action
new_files.cache()
new_count = new_files.count()  # single scan, result is now cached
print(f"Found {new_count} new files to process")


# COMMAND ----------

from pyspark.sql.functions import (
    udf, col, current_timestamp, expr
)
if new_count == 0:
    print("No new files to process. Exiting.")
else:
    # Count unique contracts for reporting
    num_contracts = new_files.select("contract_id").distinct().count()
    print(f"Processing {new_count} files from {num_contracts} contracts")

    # Partition by contract_id — all files for the same contract go to the same worker.
    # No partition count specified: Spark uses spark.sql.shuffle.partitions (default 200)
    # and AQE automatically coalesces to match actual cluster capacity at runtime.
    # This works seamlessly with autoscaling clusters.
    extracted = (
        new_files
        .repartition("contract_id")
        .withColumn("result", extract_text_from_path(col("file_path"), col("file_type")))
        .select(
            col("contract_id"),
            col("file_id"),
            col("filename"),
            col("file_type"),
            col("file_path"),
            col("file_size"),
            col("result.full_text"),
            col("result.sections"),
            col("result.page_count"),
            col("result.char_count"),
            col("result.extraction_status"),
            col("result.error_message"),
            current_timestamp().alias("extracted_at"),
        )
    )

    # Write to Delta — append mode for incremental loads
    (
        extracted
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(FULL_TABLE_NAME)
    )

    # Report results
    result_summary = spark.read.table(FULL_TABLE_NAME).filter(
        col("extracted_at") >= current_timestamp() - expr("INTERVAL 5 MINUTES")
    )
    success_count = result_summary.filter(col("extraction_status") == "success").count()
    error_count = result_summary.filter(col("extraction_status") == "error").count()

    print(f"Extraction complete: {success_count} succeeded, {error_count} failed")

    # Show any errors for debugging
    if error_count > 0:
        print("Failed files:")
        result_summary.filter(col("extraction_status") == "error").select(
            "filename", "error_message"
        ).show(truncate=100)

# COMMAND ----------

test = spark.table(FULL_TABLE_NAME)

# COMMAND ----------

test = test.toPandas()

# COMMAND ----------

test

# COMMAND ----------

  # Report results
    result_summary = spark.read.table(FULL_TABLE_NAME).filter(
        col("extracted_at") >= current_timestamp() - expr("INTERVAL 5 MINUTES")
    )
    success_count = result_summary.filter(col("extraction_status") == "success").count()
    error_count = result_summary.filter(col("extraction_status") == "error").count()

    print(f"Extraction complete: {success_count} succeeded, {error_count} failed")

    # Show any errors for debugging
    if error_count > 0:
        print("Failed files:")
        result_summary.filter(col("extraction_status") == "error").select(
            "filename", "error_message"
        ).show(truncate=100)
