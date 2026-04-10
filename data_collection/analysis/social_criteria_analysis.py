# Databricks notebook source
# MAGIC %run ./utils

# COMMAND ----------

!pip install openpyxl

# COMMAND ----------

import pandas as pd
path = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/criteria/matched_filtered (1).xlsx'
test= pd.read_excel(path, sheet_name='matched')

# COMMAND ----------

list_contract = spark.table('prd_mega.sprocu92.contract_list')
pairs = list_contract.select(["cNoticeId", "contractTitle", "noticeId", "noticeNo"]).toPandas()

# COMMAND ----------

test = test.merge(pairs, left_on='id', right_on='cNoticeId', how='left')[['match', 'id', 'criteria_index',  'noticeNo', 'original_romanian', 'translated_english','reasoning']]

# COMMAND ----------

test

# COMMAND ----------

merged_criteria.documentId = merged_criteria.documentId.astype('int')

# COMMAND ----------

test.to_csv('')

# COMMAND ----------

test

# COMMAND ----------

test.to_csv('/Volumes/prd_mega/sprocu92/vprocu92/Workspace/criteria/matched_final.csv', index=False)

# COMMAND ----------

# Path in DBFS (the source file)
src_path = "dbfs:/Volumes/prd_mega/sprocu92/vprocu92/Workspace/invite_contract.Rdata"

# Destination on the driver node (temporary location)
dst_path = "file:/tmp/invite_contract.Rdata"

# Copy the file from DBFS to the driver node
dbutils.fs.cp(src_path, dst_path, recurse=False)

# Show a download link for the file
displayHTML(
    f'<a href="/files/tmp/invite_contract.Rdata" download>'
    f'Download invite_contract.Rdata</a>'
)

# COMMAND ----------

SOCIAL_CONTRACT_CRITERIA = 'prd_mega.sprocu92.social_contract_criteria'
SOCIAL_ENTERPRISE_CONTRACT_CRITERIA = 'prd_mega.sprocu92.social_enterprise_contract_criteria'

SOCIAL_CRITERIAS = {
    "A. Social Return (employment of disadvantaged groups) ": "Clauses requiring or incentivising the contractor to employ people from disadvantaged / vulnerable groups (young people, Roma, disabled, etc.) or to create training/apprenticeship places, linked to the specific contract. Or giving priorities to social-economy actors or entities employing disadvantaged people. ",
    "B. Decent Work & Labour Conditions ": "Clauses about respecting labour law, ILO conventions, transparent and predictable working conditions, health & safety, non-exploitative conditions – both in Romania and in global supply chains. ",
    "C. Accessibility & Design for All ": "Accessibility for persons with disabilities and older people in goods, services and works – and any “design for all” requirements.",
    "D. Equality, Diversity & Non-Discrimination ": "Measures promoting gender equality, equal pay, non-discrimination (race, ethnicity, disability, age, etc.), diversity in the workforce, work–life balance",
    "E Human Rights & Ethical Trade": "Explicit “ethical trade”, “responsible sourcing” or “international social conditions” requirements: human rights, due diligence, risk mapping in global supply chains, especially high-risk sectors (textiles, electronics, agro-food, etc.). ",
}

# def get_prompt(contract_criteria, social_criteria):
#     prompt = "I am a world class procurement specialist. I have a list of model criteria for social procurement. I also have a criteria coming from an actual contract notice. I would like to know if the actual criteria is a match for one of the model criterias."
#     prompt += 'The actual criteria is in Romanian. Please translate it to English.'
#     prompt += 'Please return a JSON with the following keys:  "match", "criteria_from_actual_contract_in_original_romanian", "criteria_from_actual_contract_translated_in_english'
#     prompt += 'the the value for the "match" should contain the id of the model criteria that matches the actual criteria. Please just give an alphabet id. (A, B, C, D or E). If there is no match, just say NA'

#     prompt += f"Model criteria: {social_criteria}"
#     prompt += f"Actual criteria: {contract_criteria}"
#     return prompt

# COMMAND ----------

def get_prompt(contract_criteria, social_criteria):
    prompt = f"""
    You are an expert procurement auditor specializing in social responsibility compliance. 
    Your task is to determine if a specific 'Contract Clause' aligns with any 'Model Social Criteria'.

    ### INPUT DATA
    1. Model Social Criteria (Reference): 
    {social_criteria}

    2. Actual Contract Clause (Romanian): 
    {contract_criteria}

    ### INSTRUCTIONS
    STEP 1: Translate the Contract Clause accurately into English, preserving legal and technical nuances.
    STEP 2: Analyze the core requirement of the translated clause. 
    STEP 3: Compare this requirement against the Model Social Criteria. 
    STEP 4: Validation Check - Does the Contract Clause explicitly require the same outcome as a Model Criterion? If it is only vaguely related, it is NOT a match.
    
    ### OUTPUT FORMAT
    Return ONLY a JSON object with this structure:
    {{
        "reasoning": "A brief explanation of why this matches or why it is NA",
        "match": "ID (A, B, C, etc.) or NA",
        "original_romanian": "{contract_criteria}",
        "translated_english": "English translation here"
    }}
    """
    return prompt

# COMMAND ----------

criteria = spark.read.table(SOCIAL_CONTRACT_CRITERIA)
criteria = criteria.toPandas()
social_enterprise_criteria = spark.read.table(SOCIAL_ENTERPRISE_CONTRACT_CRITERIA)
social_enterprise_criteria = social_enterprise_criteria.toPandas()
# criteria = criteria[criteria.noticeAwardCriteriaName.str.contains('social')] # this is for testing
# criteria = criteria[: 3000]

# COMMAND ----------

import pandas as pd
merged_criteria = pd.concat([criteria, social_enterprise_criteria], ignore_index=True) \
                    .drop_duplicates(subset=["documentId", 'criteria_index'])

# Show the merged result
len(merged_criteria)

# COMMAND ----------


import pandas as pd
df = pd.DataFrame()
FOLDER = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/criteria'

for i in range(0,2):
    index = 999 + i*1000
    tmp = pd.read_csv(FOLDER + '/filtered_'+str(index)+'.csv')
    df = pd.concat([df, tmp])

tmp = pd.read_csv(FOLDER + '/filtered_2211.csv')
df = pd.concat([df, tmp])

# COMMAND ----------

df.to_csv('/Volumes/prd_mega/sprocu92/vprocu92/Workspace/criteria/matched_final.xlsx', index=False)

# COMMAND ----------

# Create a dynamic "test" column by concatenating the values from each row
merged_criteria['test'] = merged_criteria.apply(
    lambda r: f"{r.noticeAwardCriteriaName}:\n\n {r.noticeAwardCriteriaDescription},\n\n {r.algorithmDescription}",
    axis=1
)

# COMMAND ----------

display(merged_criteria[merged_criteria['documentId'].astype(str) == '100150758'][['documentId', 'criteria_index','test']])

# COMMAND ----------

df.match.value_counts()


# COMMAND ----------

merged_criteria = merged_criteria.reset_index()

# COMMAND ----------

len(merged_criteria)

# COMMAND ----------

x

# COMMAND ----------

chat = Chat()
import json
import pandas as pd
results = []
for index, social_criteria in merged_criteria.iterrows():
    try:
        description = social_criteria.noticeAwardCriteriaDescription
        name = social_criteria.noticeAwardCriteriaName
        detail = social_criteria.algorithmDescription
        prompt = get_prompt(f"{name}: {description}, {detail}", SOCIAL_CRITERIAS)
        message = chat.get_response(prompt=prompt)
        message = message.choices[0].message.content
        # json_string = message['text'].removeprefix("```json").removesuffix("```").strip()
        result = json.loads(message)
        result['id'] = social_criteria.documentId
        result['criteria_index'] = social_criteria.criteria_index
        results.append(result)
    except Exception as e:
        print("skipped: contractID",social_criteria.documentId, " criteriaID: ", social_criteria.criteria_index)
    if (index+1) % 1000 == 0:
        print(index)
        pd.DataFrame(results).to_csv(f'{FOLDER}/raw1_{index}.csv', index=False)
        results = []

# COMMAND ----------

import pandas as pd
FOLDER = '/Volumes/prd_mega/sprocu92/vprocu92/Workspace/criteria'
final = pd.read_csv(FOLDER + '/merged_final.csv')

# COMMAND ----------

final = final[2000:]

# COMMAND ----------

final

# COMMAND ----------

chat = Chat()
import json
import pandas as pd
results = []
for index, social_criteria in final.iterrows():
    try:
        original_criteria = social_criteria['criteria_from_actual_contract_in_original_romanian']
        prompt = get_prompt(original_criteria, SOCIAL_CRITERIAS)
        message = chat.get_response(prompt=prompt)
        message = message.choices[0].message.content
        # json_string = message['text'].removeprefix("```json").removesuffix("```").strip()
        result = json.loads(message)
        result['id'] = social_criteria.id
        result['criteria_index'] = social_criteria.criteria_index
        results.append(result)
    except Exception as e:
        print(e)
        print("skipped: contractID",social_criteria.id, " criteriaID: ", social_criteria.criteria_index)
    if (index+1) % 1000 == 0:
        print(index)
        pd.DataFrame(results).to_csv(f'{FOLDER}/filtered_{index}.csv', index=False)
        results = []

if len(results) > 0:
    pd.DataFrame(results).to_csv(f'{FOLDER}/filtered_{index}.csv', index=False)

# COMMAND ----------

import pandas as pd
merged1 = pd.DataFrame()
start = 999
for i in range(0, 13000, 1000):
    index = start + i 
    tmp = pd.read_csv(FOLDER + f'/raw_{index}.csv')
    if 'criteria_from_actual_contract_translated_in_englishthe' in tmp:
        print(index)
    merged1 = pd.concat([merged1, tmp])

# COMMAND ----------

import numpy as np

# COMMAND ----------

merged1 = merged1[merged1['criteria_from_actual_contract_translated_in_english'].isnull()]

# COMMAND ----------

columns = ['match', 'criteria_from_actual_contract_in_original_romanian', 'criteria_from_actual_contract_translated_in_english', 'id' ]
merged1 = merged1[columns]


# COMMAND ----------

merged = pd.read_csv(FOLDER + '/merged.csv')


# COMMAND ----------

merged1 = merged1[merged1.match.isin(['A', 'B', 'C', 'D', 'E'])]


# COMMAND ----------


final = pd.concat([merged, merged1])

# COMMAND ----------

final.to_csv(FOLDER + '/merged_final.csv', index=False)

# COMMAND ----------

len(final)

# COMMAND ----------


