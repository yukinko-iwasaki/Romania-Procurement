# Databricks notebook source
# MAGIC %run ../analysis/utils

# COMMAND ----------

import requests
import pandas as pd
import json
import datetime
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
DEST_FOLDER = "/Volumes/prd_mega/sprocu92/vprocu92/Documents/raw/"
DEST_TABLE = 'prd_mega.sprocu92.raw_contracts'
LIST_TABLE = 'prd_mega.sprocu92.contract_list'
FILE_LIST = 'prd_mega.sprocu92.contracts_file_metadata'

http = requests.Session()

# COMMAND ----------

appended = pd.read_csv('/Volumes/prd_mega/sprocu92/vprocu92/Workspace/df_batch_output.csv')

# COMMAND ----------

contract_list = spark.read.table(LIST_TABLE).select(['sysNoticeTypeId', 'cNoticeId', 'noticeStateDate']).toPandas()
contract_list = contract_list[contract_list['sysNoticeTypeId'].isin([2])] 
contract_list.sort_values(by='cNoticeId', inplace=True)

# COMMAND ----------

# DBTITLE 1,est
tobe = contract_list[~contract_list['cNoticeId'].astype(str).isin(downloaded)]
tobe.to_csv('/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_list_todo.csv', index=False)

# COMMAND ----------



# COMMAND ----------

import os 
BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files'
WRITE_BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files_unpacked'
downloaded = os.listdir(BASE_PATH)

# COMMAND ----------

contract_list[~contract_list['cNoticeId'].astype(str).isin(downloaded)]


# COMMAND ----------

print('number of total contracts: ' + str(len(contract_list)))
print('number of downloaded contracts: ' +str(len(completed_ids)))
print('number of extracted contracts: ' + str(unpakced) )

# COMMAND ----------

print('number of total contracts: ' + str(len(contract_list)))
print('number of downloaded contracts: ' +str(len(completed_ids)))
print('number of extracted contracts: ' + str(unpakced) )

# COMMAND ----------

start_index = contract_list[contract_list.cNoticeId.astype(str) == completed['documentId'].iloc[-1]].cNoticeId.values[0]
counter = len(contract_list[contract_list.cNoticeId.astype(str) <=str(start_index)])
counter

# COMMAND ----------



# COMMAND ----------

FILES_LIST_URL = 'https://www.e-licitatie.ro/api-pub/NoticeCommon/GetDfNoticeSectionFiles'
BASE_URL = 'https://www.e-licitatie.ro'
BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files'
BATCH_DF_SIZE = 1000
results = []

for idx, row in enumerate(contract_list.itertuples()):
    failed_extractions = []
    failed_downloads = []
    contract_id = str(row.cNoticeId)
    document_type = row.sysNoticeTypeId

    if contract_id in completed_ids:
        continue

    # Step 1: Extract file list
    try:
        files_response = http.get(
            f'{FILES_LIST_URL}/?initNoticeId={contract_id}&sysNoticeTypeId={document_type}',
            headers={"Referer": f"{BASE_URL}/pub/notices/c-notice/v2/view/{contract_id}"},
            timeout=30
        )

        if not files_response.content or files_response.status_code != 200:
            print(f"[{contract_id}] Bad response — Status: {files_response.status_code}")
            failed_extractions.append({
                "contract_id": contract_id,
                "error": f"HTTP {files_response.status_code}",
                "http_status": files_response.status_code
            })
            continue

        files_list_data = files_response.content.decode("utf-8")

    except Exception as e:
        failed_extractions.append({"contract_id": contract_id, "error": str(e), "http_status": None})
        raise e

    # Step 2: Immediately download matched files
    downloaded_files = []
    failed_files = []
    skipped_files = []
    try:
        files_list = json.loads(files_list_data)
        for doc in files_list.get('dfNoticeDocs', []):
            doc_name = doc.get('noticeDocumentName', '')
            doc_url = doc.get('noticeDocumentUrl', '')

            if 'contract' not in doc_name.lower() and 'acord' not in doc_name.lower():
                skipped_files.append(doc_name)
                continue

            try:
                headers = {
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                    "Accept": "application/json, text/plain, */*",
                    "Accept-Language": "en-US,en;q=0.9",
                    "Referer": f"{BASE_URL}/pub/notices/c-notice/v2/view/{contract_id}",
                    "X-Requested-With": "XMLHttpRequest"
                }
                file_response = http.get(
                    f'{BASE_URL}/{doc_url}',
                    headers=headers,
                    timeout=60
                )
                write_folder = f'{BASE_PATH}/{contract_id}'
                os.makedirs(write_folder, exist_ok=True)
                file_path = f'{write_folder}/{doc_name}'

                with open(file_path, 'wb') as f:
                    f.write(file_response.content)

                downloaded_files.append({
                    "fileName": doc_name,
                    "fileUrl": doc_url,
                    "fileSizeBytes": len(file_response.content),
                    "httpStatus": file_response.status_code,
                    "downloadedAt": datetime.datetime.utcnow().isoformat(),
                    "localPath": file_path
                })
                print(f"[{contract_id}] ✓ {doc_name}")

            except Exception as e:
                failed_files.append(doc_name)
                failed_downloads.append({"contract_id": contract_id, "doc_name": doc_name, "error": str(e)})
                print(f"[{contract_id}] ✗ {doc_name}: {e}")

    except (json.JSONDecodeError, KeyError) as e:
        print(f"[{contract_id}] Failed to parse file list: {e}")
        raise e

    # Step 3: Compile metadata
    results.append({
        "documentId": contract_id,
        "filelist": files_list_data,
        "totalDocsInResponse": len(files_list.get('dfNoticeDocs', [])),
        "totalMatched": len(downloaded_files) + len(failed_files),
        "totalDownloaded": len(downloaded_files),
        "totalFailed": len(failed_files),
        "totalSkipped": len(skipped_files),
        "downloadedFileNames": json.dumps([f["fileName"] for f in downloaded_files]),
        "failedFileNames": json.dumps(failed_files),
        "skippedFileNames": json.dumps(skipped_files),
        "downloadDetails": json.dumps(downloaded_files),
        "processedAt": datetime.datetime.utcnow().isoformat()
    })

    # Step 4: Batch write to Delta Lake
    if (len(results) >= BATCH_DF_SIZE) or (idx + 1 == len(contract_list)):
        if results:
            schema = StructType([
                StructField("documentId", StringType(), True),
                StructField("filelist", StringType(), True),
                StructField("totalDocsInResponse", IntegerType(), True),
                StructField("totalMatched", IntegerType(), True),
                StructField("totalDownloaded", IntegerType(), True),
                StructField("totalFailed", IntegerType(), True),
                StructField("totalSkipped", IntegerType(), True),
                StructField("downloadedFileNames", StringType(), True),
                StructField("failedFileNames", StringType(), True),
                StructField("skippedFileNames", StringType(), True),
                StructField("downloadDetails", StringType(), True),
                StructField("processedAt", StringType(), True),
            ])
            df_batch = spark.createDataFrame(
                [(
                    r["documentId"], r["filelist"], r["totalDocsInResponse"],
                    r["totalMatched"], r["totalDownloaded"], r["totalFailed"],
                    r["totalSkipped"], r["downloadedFileNames"], r["failedFileNames"],
                    r["skippedFileNames"], r["downloadDetails"], r["processedAt"]
                ) for r in results],
                schema=schema
            )
            df_batch.write.format("delta").mode("append").saveAsTable(FILE_LIST)
            print(f"Saved batch {idx // BATCH_DF_SIZE + 1} to Delta Lake ({len(results)} records)")
            results = []

# COMMAND ----------

!pip install asn1crypto

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

WRITE_BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files_unpacked'
BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files'
import os
downloaded = os.listdir(BASE_PATH)
unpacked = os.listdir(WRITE_BASE_PATH)
print(f"Downloaded: {len(downloaded)}")
print(f"Unpacked: {len(unpacked)}")

# COMMAND ----------

contract_list =[f for f in downloaded if f not in unpacked]

# COMMAND ----------

unpacked.sort()

# COMMAND ----------

unpacked[-1]

# COMMAND ----------

# import os
# from concurrent.futures import ThreadPoolExecutor, as_completed
# from asn1crypto import cms

# BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files'
# WRITE_BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files_unpacked'

# def process_file(contract, doc):
#     write_folder_name = os.path.join(WRITE_BASE_PATH, contract)
#     read_path = os.path.join(BASE_PATH, contract, doc)
    
#     # Standard logic for file names
#     if doc.lower().endswith(('.p7m', '.p7s')):
#         write_file = os.path.join(write_folder_name, os.path.splitext(doc)[0])
#     else:
#         write_file = os.path.join(write_folder_name, doc)

#     # 1. Skip if exists to save I/O
#     if os.path.exists(write_file):
#         return None 

#     # 2. Create directory only when needed
#     os.makedirs(write_folder_name, exist_ok=True)

#     with open(read_path, "rb") as f:
#         file_data = f.read()

#     if doc.lower().endswith(('.p7m', '.p7s')):
#         content_info = cms.ContentInfo.load(file_data)
#         compressed_data = content_info['content']
#         payload = compressed_data['encap_content_info']['content'].native
#     else:
#         payload = file_data

#     with open(write_file, "wb") as f:
#         f.write(payload)
    
#     return f"{contract}/{doc}"

# # Use a Generator to yield tasks one-by-one (Memory Efficient)
# def task_generator(contracts):
#     for contract in contracts:
#         try:
#             # Using scandir is faster and more memory-efficient than listdir
#             with os.scandir(os.path.join(BASE_PATH, contract)) as entries:
#                 for entry in entries:
#                     if entry.is_file():
#                         yield (contract, entry.name)
#         except Exception as e:
#             print(f"Error accessing contract {contract}: {e}")

# # Process in parallel
# max_workers = 32
# count = 0

# with ThreadPoolExecutor(max_workers=max_workers) as executor:
#     # We submit tasks in a controlled way
#     futures = {executor.submit(process_file, c, d): (c, d) for c, d in task_generator(contract_list)}
    
#     for future in as_completed(futures):
#         res = future.result()
#         count += 1
        
#         # Only print every 500 files to keep the Driver log clean
#         if res and count % 500 == 0:
#             print(f"Processed {count} files...")
            
#         if future.exception():
#             c, d = futures[future]
#             print(f"FAILED: {c}/{d} -> {future.exception()}")

# print(f"Finished. Total files processed/checked: {count}")

# COMMAND ----------

import os
from concurrent.futures import ProcessPoolExecutor, as_completed
from asn1crypto import cms

# Configuration
BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files'
WRITE_BASE_PATH = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files_unpacked'

def process_file(contract, doc):
    try:
        write_folder_name = os.path.join(WRITE_BASE_PATH, contract)
        read_path = os.path.join(BASE_PATH, contract, doc)
        
        # Fast string check for extension
        is_p7 = doc.lower().endswith(('.p7m', '.p7s'))
        write_file = os.path.join(write_folder_name, os.path.splitext(doc)[0] if is_p7 else doc)

        # 1. Skip if exists (Network I/O check)
        if os.path.exists(write_file):
            return None 

        with open(read_path, "rb") as f:
            file_data = f.read()

        if is_p7:
            # PERFORMANCE WIN: Accessing .contents directly skips the expensive ASN.1 -> Python Dict conversion
            content_info = cms.ContentInfo.load(file_data)
            payload = content_info['content']['encap_content_info']['content'].contents
        else:
            payload = file_data

        # Ensure directory exists only right before writing
        os.makedirs(write_folder_name, exist_ok=True)
        
        with open(write_file, "wb") as f:
            f.write(payload)
        
        return f"{contract}/{doc}"
    except Exception as e:
        return f"FAIL: {contract}/{doc} -> {str(e)}"

# --- Execution Logic ---

# 1. Pre-scan (Avoids keeping network handles open)
all_tasks = []
for contract in contract_list:
    path = os.path.join(BASE_PATH, contract)
    if os.path.exists(path):
        with os.scandir(path) as entries:
            all_tasks.extend([(contract, entry.name) for entry in entries if entry.is_file()])

print(f"Total files found: {len(all_tasks)}")

# 2. Parallel Processing
# In Databricks, use a conservative worker count to avoid saturating the mount's bandwidth.
# 8-16 is usually the sweet spot for network-heavy tasks.
max_workers = 12 
count = 0
processed = 0

with ProcessPoolExecutor(max_workers=max_workers) as executor:
    futures = {executor.submit(process_file, c, d): (c, d) for c, d in all_tasks}
    
    for future in as_completed(futures):
        count += 1
        result = future.result()
        
        if result:
            if result.startswith("FAIL"):
                print(result)
            else:
                processed += 1
        
        if count % 500 == 0:
            print(f"Status: {count}/{len(all_tasks)} files checked...")

print(f"Done! Extracted {processed} new files.")

# COMMAND ----------

payload

# COMMAND ----------

problem_file = "/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files_test/100144453/Model contract__19.04.2022-semnat.pdf.p7s"

with open(problem_file, "rb") as f:
    data = f.read()

print(f"Size: {len(data)} bytes")
print(f"Hex:  {data.hex()}")
print(f"Text: {data}")  # in case it's a URL or path string

# COMMAND ----------

print(f"DEBUG: File: {doc} | Size: {len(file_data)} bytes")
print(f"DEBUG: First 10 bytes (hex): {file_data[:10].hex()}")
print(f"DEBUG: First 10 bytes (ascii): {file_data[:10]}")   

# COMMAND ----------

## temp files unzip

DEST_FOLDER = "/Volumes/prd_mega/sprocu92/vprocu92/Documents/raw/"


# COMMAND ----------

!ls "/Volumes/prd_mega/sprocu92/vprocu92/Documents/uploaded/contract_files.zip"

# COMMAND ----------

import os
import zipfile

# Path to the zip file
zip_path = "/Volumes/prd_mega/sprocu92/vprocu92/Documents/uploaded/contract_files2.zip"

# Destination folder for extracted files
extract_path = "/Volumes/prd_mega/sprocu92/vprocu92/Documents/uploaded/contract_files_unzipped2"

# Ensure the destination folder exists
os.makedirs(extract_path, exist_ok=True)

# Unzip the archive
with zipfile.ZipFile(zip_path, "r") as zf:
    zf.extractall(extract_path)

# Show the extracted files
display([os.path.join(extract_path, f) for f in os.listdir(extract_path)])

# COMMAND ----------

test_list = os.listdir("/Volumes/prd_mega/sprocu92/vprocu92/Documents/uploaded/contract_files_unzipped/contract_files")

# COMMAND ----------

DST_ROOT = "/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files"
dst_test = os.listdir(DST_ROOT)

# COMMAND ----------

len(dst_test)

# COMMAND ----------

test_list.sort()


# COMMAND ----------

duplicates = [f for f in test_list if f in dst_test]

# COMMAND ----------

len(duplicates)

# COMMAND ----------

print(test_list[0], test_list[-1])
print(dst_test[0], dst_test[-1] )

# COMMAND ----------

source_contracts = os.listdir(SRC_ROOT)
dest_contracts = os.listdir(DST_ROOT)

# COMMAND ----------

len(dest_contracts)

# COMMAND ----------

import os
import shutil

# Paths
SRC_ROOT="/Volumes/prd_mega/sprocu92/vprocu92/Documents/uploaded/contract_files_unzipped2/contract_files"
DST_ROOT = "/Volumes/prd_mega/sprocu92/vprocu92/Workspace/contract_files"

duplicate_folders = []  # will hold destination folder paths that were skipped
# Walk through source tree, preserving folder hierarchy
for root, dirs, files in os.walk(SRC_ROOT):
    if not files:
        continue
    print(f"Processing {root}")
    # Relative path from the source root
    rel_path = os.path.relpath(root, SRC_ROOT)
    # Corresponding destination directory
    dst_dir = os.path.join(DST_ROOT, rel_path)

    # If the destination folder already exists and is non‑empty, treat it as a duplicate folder
    if os.path.isdir(dst_dir) and os.listdir(dst_dir):
        duplicate_folders.append(dst_dir)
        # Skip processing files in this folder
        continue

    # Ensure the destination folder exists
    os.makedirs(dst_dir, exist_ok=True)

    for fname in files:
        src_file = os.path.join(root, fname)
        dst_file = os.path.join(dst_dir, fname)

        # Move the file (no per‑file duplicate check needed because whole folder is unique)
        shutil.move(src_file, dst_file)
print(f"Move completed. Skipped {len(duplicate_folders)} duplicate folder(s).")
if duplicate_folders:
    print(duplicate_folders)

# COMMAND ----------

root

# COMMAND ----------

files

# COMMAND ----------

dirs

# COMMAND ----------

files

# COMMAND ----------

number of total contracts: 47555
number of downloaded contracts: 10799
number of extracted contracts: 8068
