# Databricks notebook source
# MAGIC %pip install openai azure-identity --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
import time
from datetime import datetime
from pydantic import BaseModel, Field
from azure.identity import get_bearer_token_provider, ClientSecretCredential
from openai import AzureOpenAI

# COMMAND ----------


# -- Update these to match your environment --
CATALOG = "prd_mega"
SCHEMA = "sprocu92"

# Source table (output of extraction pipeline)
SOURCE_TABLE = f"{CATALOG}.{SCHEMA}.extracted_contracts"

# Target table for LLM analysis results
ANALYSIS_TABLE = f"{CATALOG}.{SCHEMA}.clause_analysis"

# Rate limiting — adjust based on your API quota
REQUESTS_PER_MINUTE = 30
DELAY_BETWEEN_REQUESTS = 60.0 / REQUESTS_PER_MINUTE

# Retry config
MAX_RETRIES = 3
RETRY_BACKOFF_BASE = 2  # exponential backoff: 2s, 4s, 8s


# COMMAND ----------

SOCIAL_CRITERIAS = {
    "A. Social Return (employment of disadvantaged groups)": (
        "Clauses requiring or incentivising the contractor to employ people from "
        "disadvantaged / vulnerable groups (young people, Roma, disabled, etc.) or "
        "to create training/apprenticeship places, linked to the specific contract. "
        "Or giving priorities to social-economy actors or entities employing "
        "disadvantaged people."
    ),
    "B. Decent Work & Labour Conditions": (
        "Clauses about respecting labour law, ILO conventions, transparent and "
        "predictable working conditions, health & safety, non-exploitative "
        "conditions – both in Romania and in global supply chains."
    ),
    "C. Accessibility & Design for All": (
        "Accessibility for persons with disabilities and older people in goods, "
        "services and works – and any 'design for all' requirements."
    ),
    "D. Equality, Diversity & Non-Discrimination": (
        "Measures promoting gender equality, equal pay, non-discrimination "
        "(race, ethnicity, disability, age, etc.), diversity in the workforce, "
        "work–life balance."
    ),
    "E. Human Rights & Ethical Trade": (
        "Explicit 'ethical trade', 'responsible sourcing' or 'international social "
        "conditions' requirements: human rights, due diligence, risk mapping in "
        "global supply chains, especially high-risk sectors (textiles, electronics, "
        "agro-food, etc.)."
    ),
}

# COMMAND ----------

# JSON schema defined directly — no Pydantic version dependency
RESPONSE_SCHEMA = {
    "name": "contract_social_clause_analysis",
    "strict": True,
    "schema": {
        "type": "object",
        "properties": {
            "criteria_results": {
                "type": "array",
                "description": "Analysis results for each of the 5 social criteria",
                "items": {
                    "type": "object",
                    "properties": {
                        "criteria_key": {
                            "type": "string",
                            "description": "The criteria identifier: 'A', 'B', 'C', 'D', or 'E'"
                        },
                        "match": {
                            "type": "string",
                            "description": "'yes' if found, 'no' if not, 'unclear' if ambiguous"
                        },
                        "criteria_from_actual_contract_in_original_romanian": {
                            "type": "string",
                            "description": "Exact text from the contract in Romanian. Empty string if no match."
                        },
                        "criteria_from_actual_contract_translated_in_english": {
                            "type": "string",
                            "description": "English translation of the matched text. Empty string if no match."
                        },
                       "confidence_score": {
                            "type": "number",
                            "description": "Confidence score from 0.0 to 1.0. 0.0 = no match at all, 0.5 = ambiguous/partial match, 1.0 = exact clear match. Use the full range."
                        },
                        "reasoning": {
                            "type": "string",
                            "description": "Brief explanation of the assessment"
                        }
                    },
                    "required": [
                        "criteria_key", "match",
                        "criteria_from_actual_contract_in_original_romanian",
                        "criteria_from_actual_contract_translated_in_english",
                        "confidence_score", "reasoning"
                    ],
                    "additionalProperties": False
                }
            },
            "contract_summary": {
                "type": "string",
                "description": "1-2 sentence summary of the contract's social clause coverage"
            }
        },
        "required": ["criteria_results", "contract_summary"],
        "additionalProperties": False
    }
}

# COMMAND ----------

class Chat:
    def __init__(self):
        credential = ClientSecretCredential(
            tenant_id=dbutils.secrets.get(scope="DAPGPTKEYVAULT", key="GPT-APIM-Tenant-ID"),
            client_id=dbutils.secrets.get(scope="DAPGPTKEYVAULT", key="GPT-APIM-Client-ID"),
            client_secret=dbutils.secrets.get(scope="DAPGPTKEYVAULT", key="GPT-APIM-Client-Secret"),
        )
        token_provider = get_bearer_token_provider(
            credential,
            dbutils.secrets.get(scope="DAPGPTKEYVAULT", key="GPT-APIM-Token-Cred"),
        )
        self.client = AzureOpenAI(
            azure_endpoint="https://azapim.worldbank.org/conversationalai/v2/openai/deployments/gpt-5/chat/completions?api-version=2025-01-01-preview",
            azure_ad_token_provider=token_provider,
            api_version="2025-04-01-preview",
        )

    def analyze_contract(self, contract_text: str, filename: str) -> dict:
        """Send contract text to LLM and return structured social clause analysis."""

        # Build the criteria list for the prompt
        criteria_block = "\n".join(
            f"  {key}: {desc}" for key, desc in SOCIAL_CRITERIAS.items()
        )

        prompt = f"""You are an expert legal analyst specializing in public procurement and social clauses in Romanian contracts.

Analyze the following contract text and determine whether each of the social criteria listed below is present in the contract.

SOCIAL CRITERIA TO CHECK:
{criteria_block}

INSTRUCTIONS:
- For each criteria (A through E), determine if the contract contains clauses that match.
- If a match is found, extract the EXACT text from the contract in its original Romanian language.
- Provide an English translation of the matched text.
- If no match is found, set match to "no" and leave the text fields as empty strings.
- Use "unclear" only when the contract contains language that partially or ambiguously relates to a criteria.
- Provide a confidence_score from 0.0 to 1.0:
  0.0 = definitely no match, no relevant language at all
  0.1-0.3 = very weak/tangential relation, likely not a real match
  0.4-0.6 = ambiguous, partial match, or could belong to multiple criteria
  0.7-0.8 = strong match with minor ambiguity
  0.9-1.0 = exact, clear, unambiguous match
- Provide brief reasoning for each assessment.
- When a contract clause could match multiple criteria, assign the score that reflects how well it fits EACH criteria independently. This allows overlaps to be resolved by comparing scores.
- Be thorough: check the entire document including tables, annexes, and fine print.

CONTRACT FILE: {filename}
CONTRACT TEXT:
{contract_text}
"""

        response = self.client.chat.completions.create(
            model="gpt-5",
            messages=[{"role": "user", "content": prompt}],
            response_format={"type": "json_schema", "json_schema": RESPONSE_SCHEMA},
            max_completion_tokens=5000,
        )

        return {
            "response": json.loads(response.choices[0].message.content),
            "usage": {
                "prompt_tokens": response.usage.prompt_tokens,
                "completion_tokens": response.usage.completion_tokens,
                "total_tokens": response.usage.total_tokens,
            },
        }


chat = Chat()
print("LLM client initialized successfully")

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {ANALYSIS_TABLE} (
        contract_id STRING COMMENT 'Contract ID from folder name',
        file_id STRING COMMENT 'File dedup key from extraction table',
        filename STRING COMMENT 'Original filename',
        criteria_key STRING COMMENT 'Social criteria identifier (A-E)',
        criteria_name STRING COMMENT 'Full criteria name',
        match STRING COMMENT 'yes, no, or unclear',
        evidence_romanian STRING COMMENT 'Matched text in original Romanian',
        evidence_english STRING COMMENT 'Matched text translated to English',
        confidence_score DOUBLE COMMENT 'Confidence score 0.0 to 1.0',
        reasoning STRING COMMENT 'LLM reasoning for the assessment',
        contract_summary STRING COMMENT 'Overall social clause coverage summary',
        prompt_tokens INT COMMENT 'Tokens used in prompt',
        completion_tokens INT COMMENT 'Tokens used in completion',
        model_version STRING COMMENT 'Model used for analysis',
        analysis_status STRING COMMENT 'success or error',
        error_message STRING COMMENT 'Error details if analysis failed',
        analyzed_at TIMESTAMP COMMENT 'When analysis ran'
    )
    USING DELTA
    COMMENT 'LLM analysis of social clauses in contract files'
""")


# COMMAND ----------



# COMMAND ----------

extracted_df = spark.read.table(SOURCE_TABLE).filter("extraction_status = 'success'")

# Skip files already analyzed
try:
    already_analyzed = spark.read.table(ANALYSIS_TABLE).select("file_id").distinct()
    to_analyze = extracted_df.join(already_analyzed, on="file_id", how="left_anti")
except Exception:
    to_analyze = extracted_df

# Collect to driver for sequential processing
files_to_analyze = to_analyze.select(
    "contract_id", "file_id", "filename", "full_text"
).collect()

print(f"Files to analyze: {len(files_to_analyze)}")

# COMMAND ----------

# Reverse the order of files_to_analyze based on contract_id before displaying/processing
files_to_analyze = sorted(files_to_analyze, key=lambda r: r["contract_id"], reverse=True)
display(files_to_analyze)

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)

# Explicit schema to avoid type inference mismatches between batches
RESULTS_SCHEMA = StructType([
    StructField("contract_id", StringType(), True),
    StructField("file_id", StringType(), True),
    StructField("filename", StringType(), True),
    StructField("criteria_key", StringType(), True),
    StructField("criteria_name", StringType(), True),
    StructField("match", StringType(), True),
    StructField("evidence_romanian", StringType(), True),
    StructField("evidence_english", StringType(), True),
    StructField("confidence_score", DoubleType(), True),
    StructField("reasoning", StringType(), True),
    StructField("contract_summary", StringType(), True),
    StructField("prompt_tokens", IntegerType(), True),
    StructField("completion_tokens", IntegerType(), True),
    StructField("model_version", StringType(), True),
    StructField("analysis_status", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("analyzed_at", TimestampType(), True),
])

results = []
total = len(files_to_analyze)
errors = 0
start_time = time.time()

for i, row in enumerate(files_to_analyze):
    contract_id = row["contract_id"]
    file_id = row["file_id"]
    filename = row["filename"]
    full_text = row["full_text"]

    print(f"[{i+1}/{total}] Analyzing {filename} (contract: {contract_id})...", end=" ")

    # Skip if no text
    if not full_text or len(full_text.strip()) < 50:
        print("SKIPPED (no/insufficient text)")
        results.append(Row(
            contract_id=contract_id, file_id=file_id, filename=filename,
            criteria_key="ALL", criteria_name="ALL",
            match="no", evidence_romanian="", evidence_english="",
            confidence_score=0.0, reasoning="No extractable text in document",
            contract_summary="No text content found",
            prompt_tokens=0, completion_tokens=0,
            model_version="gpt-5", analysis_status="skipped",
            error_message="Insufficient text content",
            analyzed_at=datetime.utcnow(),
        ))
        continue

    # Retry loop with exponential backoff
    success = False
    last_error = None
    for attempt in range(MAX_RETRIES):
        try:
            result = chat.analyze_contract(full_text, filename)
            analysis = result["response"]
            usage = result["usage"]

            # One row per criteria per file
            for cr in analysis["criteria_results"]:
                results.append(Row(
                    contract_id=contract_id,
                    file_id=file_id,
                    filename=filename,
                    criteria_key=cr["criteria_key"],
                    criteria_name=dict(zip(
                        ["A", "B", "C", "D", "E"],
                        SOCIAL_CRITERIAS.keys()
                    )).get(cr["criteria_key"], cr["criteria_key"]),
                    match=cr["match"],
                    evidence_romanian=cr["criteria_from_actual_contract_in_original_romanian"],
                    evidence_english=cr["criteria_from_actual_contract_translated_in_english"],
                    confidence_score=float(cr["confidence_score"]),
                    reasoning=cr["reasoning"],
                    contract_summary=analysis["contract_summary"],
                    prompt_tokens=int(usage["prompt_tokens"]),
                    completion_tokens=int(usage["completion_tokens"]),
                    model_version="gpt-5",
                    analysis_status="success",
                    error_message=None,
                    analyzed_at=datetime.utcnow(),
                ))

            print(f"OK ({usage['total_tokens']} tokens)")
            success = True
            break

        except Exception as e:
            last_error = e
            wait_time = RETRY_BACKOFF_BASE ** (attempt + 1)
            print(f"RETRY {attempt+1}/{MAX_RETRIES} ({type(e).__name__}: {str(e)[:100]}), waiting {wait_time}s...")
            time.sleep(wait_time)

    if not success:
        errors += 1
        print(f"FAILED after {MAX_RETRIES} retries")
        results.append(Row(
            contract_id=contract_id, file_id=file_id, filename=filename,
            criteria_key="ALL", criteria_name="ALL",
            match="error", evidence_romanian="", evidence_english="",
            confidence_score=0.0, reasoning="",
            contract_summary="",
            prompt_tokens=0, completion_tokens=0,
            model_version="gpt-5", analysis_status="error",
            error_message=f"Failed after {MAX_RETRIES} retries: {str(last_error)[:500]}",
            analyzed_at=datetime.utcnow(),
        ))

    # Rate limiting
    time.sleep(DELAY_BETWEEN_REQUESTS)

    # Periodic checkpoint: write results every 100 files to avoid losing progress
    if len(results) > 0 and (i + 1) % 100 == 0:
        print(f"  Checkpoint: writing {len(results)} rows to Delta...")
        checkpoint_df = spark.createDataFrame(results, schema=RESULTS_SCHEMA)
        checkpoint_df.write.format("delta").mode("append").saveAsTable(ANALYSIS_TABLE)
        results = []  # clear buffer

elapsed = time.time() - start_time
print(f"\nDone: {total - errors} succeeded, {errors} failed, {elapsed:.0f}s elapsed")


# COMMAND ----------

checkpoint_df = spark.createDataFrame(results, schema=RESULTS_SCHEMA)
checkpoint_df.write.format("delta").mode("append").saveAsTable(ANALYSIS_TABLE)

# COMMAND ----------

table = spark.table(ANALYSIS_TABLE)

# COMMAND ----------

LIST_TABLE = 'prd_mega.sprocu92.contract_list'

list_table = spark.table(LIST_TABLE)

# COMMAND ----------

meta = list_table.select(['cNoticeId','noticeId','noticeNo', 'noticeStateDate', 'cpvCodeAndName']).toPandas()

# COMMAND ----------

meta

# COMMAND ----------

LIST_TABLE_SOCIAL = 'prd_mega.sprocu92.social_contract_list'
social_table = spark.table(LIST_TABLE_SOCIAL).toPandas()

# COMMAND ----------

social_meta = pd.merge(social_table, meta, on='cNoticeId')

# COMMAND ----------

len(social_meta)

# COMMAND ----------

social_meta = social_meta[social_meta['status'] == 5]

# COMMAND ----------

DEST_FOLDER = "/Volumes/prd_mega/sprocu92/vprocu92/Documents/"
social_meta.to_csv(f'{DEST_FOLDER}social_contract_list.csv')

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# For each contract, keep the row with the highest confidence_score
w = Window.partitionBy("contract_id").orderBy(F.desc("confidence_score"))

best_per_contract_df = (
    table
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# Filter to keep only rows where the match is "yes"
best_yes_df = best_per_contract_df.filter(F.col("match") == "yes")

display(best_yes_df)

# Count occurrences of each criteria_key in the filtered view
criteria_counts_df = best_yes_df.groupBy("criteria_key").count()

display(criteria_counts_df)

# COMMAND ----------

best_yes_df = best_yes_df.toPandas()

# COMMAND ----------

len(best_yes_df)

# COMMAND ----------



# COMMAND ----------

meta.cNoticeId = meta.cNoticeId.astype(str)
best_yes_df.contract_id = best_yes_df.contract_id.astype(str)
final = pd.merge(meta, best_yes_df, right_on='contract_id', left_on='cNoticeId', how='inner')

# COMMAND ----------

final['noticeStateDate'] = pd.to_datetime(final['noticeStateDate'])

# COMMAND ----------

final['noticeStateDate'] = pd.to_datetime(final['noticeStateDate'], utc=True);
final['year'] =  final['noticeStateDate'].dt.year

# COMMAND ----------

test_2025 = final[final['year'] == 2025]
test_2025['noticeStateDate'].min()


# COMMAND ----------

import pandas as pd

# Ensure noticeStateDate is a datetime column
final['noticeStateDate'] = pd.to_datetime(final['noticeStateDate'], errors='coerce')

# Function to compute counts per criteria_key for a given year
def count_criteria_by_year(df: pd.DataFrame, year: int) -> pd.DataFrame:
    yearly_df = df[df["noticeStateDate"].dt.year == year]
    return (
        yearly_df.groupby("criteria_key")
        .size()
        .reset_index(name="count")
        .assign(year=year)
        .loc[:, ["year", "criteria_key", "count"]]
    )

# Compute counts for 2022 and 2025
counts_2022 = count_criteria_by_year(final, 2022)
counts_2025 = count_criteria_by_year(final, 2025)

# Combine results
criteria_counts_by_year = pd.concat([counts_2022, counts_2025], ignore_index=True)

# Display the result
display(criteria_counts_by_year)

# COMMAND ----------

counts_2022

# COMMAND ----------

import pandas as pd

# Convert Spark table to pandas DataFrame
pdf = table.toPandas()

# Group by criteria_key and count occurrences
result_df = (
    pdf.groupby("criteria_key")
    .size()
    .reset_index(name="count")
)

display(result_df)

# COMMAND ----------



# COMMAND ----------

list_table = list_table.select('cNoticeId', 'noticeStateDate').toPandas()

# COMMAND ----------

list_table.max()

# COMMAND ----------



# COMMAND ----------

current_list = list_table[list_table['cNoticeId'].astype(str).isin(table.contract_id)]

# COMMAND ----------

current_list.noticeStateDate.min()
current_list.noticeStateDate.max()
print('coverage is', current_list.noticeStateDate.min(), current_list.noticeStateDate.max())

# COMMAND ----------



# COMMAND ----------


