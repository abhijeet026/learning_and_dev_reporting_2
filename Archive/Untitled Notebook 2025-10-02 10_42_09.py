# Databricks notebook source
# Upgrade to use the newest Databricks SDK and fix typing_extensions ImportError
%pip install --upgrade databricks-sdk typing_extensions pydantic

dbutils.library.restartPython()

# COMMAND ----------

!pip install transformers torch

# COMMAND ----------

import os
import requests
import numpy as np
import pandas as pd
import json

def create_tf_serving_json(data):
    return {'inputs': {name: data[name].tolist() for name in data.keys()} if isinstance(data, dict) else data.tolist()}

def score_model(dataset):
    url = 'https://onetakeda-usdev.cloud.databricks.com/serving-endpoints/translator-test/invocations'
    headers = {'Authorization': f'Bearer {os.environ.get("DATABRICKS_TOKEN")}', 'Content-Type': 'application/json'}
    ds_dict = {'dataframe_split': dataset.to_dict(orient='split')} if isinstance(dataset, pd.DataFrame) else create_tf_serving_json(dataset)
    data_json = json.dumps(ds_dict, allow_nan=True)
    response = requests.request(method='POST', headers=headers, url=url, data=data_json)
    if response.status_code != 200:
        raise Exception(f'Request failed with status {response.status_code}, {response.text}')
    return response.json()

# COMMAND ----------

!pip install mlflow

# COMMAND ----------

import mlflow
mlflow.set_registry_uri("databricks-uc")

catalog_name = "databricks_bert_models"
generate = mlflow.pyfunc.spark_udf(spark, f"models:/databricks_bert_models.models.bert_base_multilingual_cased/1", "string")

# COMMAND ----------

import pandas as pd
df = spark.createDataFrame(pd.DataFrame({"prompt":pd.Series("Paris is the [MASK] of France.")}))
generated_df = df.select(generate(df.prompt).alias('generated_text'))
display(generated_df)

# COMMAND ----------

import mlflow
mlflow.set_registry_uri("databricks-uc")

catalog_name = "databricks_bert_models"
logged_model = f"models:/{catalog_name}.models.bert_base_multilingual_cased/1"
loaded_model = mlflow.transformers.load_model(logged_model)

data = "英語で学ぶビジネス英語[MASK]"
print(loaded_model.predict(data))

# COMMAND ----------

# Import necessary libraries
from transformers import MarianMTModel, MarianTokenizer
import gradio as gr

# Define the model name
model_name = 'Helsinki-NLP/opus-mt-en-hi'

# Load the tokenizer and model
tokenizer = MarianTokenizer.from_pretrained(model_name)
model = MarianMTModel.from_pretrained(model_name)

def translate(text):
    # Tokenize the input text
    tokenized_text = tokenizer.prepare_seq2seq_batch([text], return_tensors='pt')
    
    # Perform the translation
    translation = model.generate(**tokenized_text)
    
    # Decode the translated text
    translated_text = tokenizer.decode(translation[0], skip_special_tokens=True)
    
    return translated_text

# Create a Gradio interface
iface = gr.Interface(
    fn=translate, 
    inputs=gr.Textbox(label="Enter text to translate"), 
    outputs=gr.Textbox(label="Translated text"),
    title="English to Hindi Translator",
    description="Enter English text and get the Hindi translation."
)

# Launch the Gradio interface
iface.launch()

# COMMAND ----------

score_model(dataset)

# COMMAND ----------

import datetime
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointCoreConfigInput
w = WorkspaceClient()

config = EndpointCoreConfigInput.from_dict({
    "served_models": [
        {
            "name": "translator-test",
            "model_name": "databricks_bert_models.models.bert_base_multilingual_cased",
            "model_version": "1",
            "workload_type": "GPU_SMALL",
            "workload_size": "Small",
            "scale_to_zero_enabled": "False",
        }
    ]
})
w.serving_endpoints.create(name="translator-test", config=config)


# COMMAND ----------

# Run below in a separate notebook cell
from databricks.sdk import WorkspaceClient

# Change it to your own input
dataframe_records = ["Paris is the [MASK] of France."]

w = WorkspaceClient()
response = w.serving_endpoints.query(
    name="bert_base_multilingual_cased",
    dataframe_records=dataframe_records,
)
print(response.predictions)


# COMMAND ----------

import mlflow
mlflow.set_registry_uri("databricks-uc")

catalog_name = "databricks_bert_models"
generate = mlflow.pyfunc.spark_udf(spark, f"models:/{catalog_name}.models.bert_base_multilingual_cased/1", "string")


# COMMAND ----------

import pandas as pd
df = spark.createDataFrame(pd.DataFrame({"prompt":pd.Series("Paris is the [MASK] of France.")}))
generated_df = df.select(generate(df.text).alias('generated_text'))
display(generated_df)


# COMMAND ----------

import mlflow
mlflow.set_registry_uri("databricks-uc")

catalog_name = "databricks_bert_models"
logged_model = f"models:/{catalog_name}.models.bert_base_multilingual_cased/1"
loaded_model = mlflow.transformers.load_model(logged_model)

data = "Paris is the [MASK] of France."
print(loaded_model.predict(data))