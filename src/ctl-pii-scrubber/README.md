# CTL PII scrubber

## Build

```commandline
pdm build 
```

## Deploy-development

1. Rename `*.whl` file by adding version instead of `_VERSION_` in the name
2. Add renamed file `*.whl file from ./dist/` to Databricks cluster

Additionally, place cluster_init.sh to a location in dbfs. There should already be a location at `/FileStore/init_scripts/`, if not create one. Then in the cluster configuration pane specify the path to the init script as an init script. This will likely require a restart of the 
cluster if it is running.

## Deploy-production

Will be done by CI/CD pipeline (GitHub Actions), once changes are merged into production branches (e.g. ctl-prod, tai-prod).

## Example how to use in notebook

[usage example](https://dbc-37010388-cc01.cloud.databricks.com/?o=2165274891504245#notebook/2323623736451744/command/2323623736451781)

```python
from pii_scrubber.basic_scrubber import ScrubberBasedOnKeyWords, ScrubberStrategy
from pii_scrubber.privateai_rest_api_scrubber import ScrubberPrivateAIRESTAPI
from pii_scrubber.scrubber import ScrubberContext
import pyspark.sql.functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
import yaml

config_file_path = "wakanda-data-pipeline/etl-jobs/configs/jobs-configuration/ctl-dev/ctl-dev-jobs-configs.yaml"
job_config = yaml.safe_load(open(config_file_path, "r"))

scrub_strategy = ScrubberPrivateAIRESTAPI(**job_config["privateai_config"])
sc = ScrubberContext(strategy=scrub_strategy)

def scrub(payload: str) -> str:
    return sc.post(text=payload)

scrub_udf = udf(scrub, StringType())

def scrub_extended(payload: str, enable_entities: list = [], disable_entities: list = []) -> str:
    return sc.post_with_entities(text=payload, enable_entities=enable_entities, disable_entities=disable_entities)

scrub_extended_udf = udf(scrub_extended, StringType())

record_multi_line = """Welcome to 988 Suicide & Crisis Lifeline
Para español por favor responda con la palabra AYUDA
Respond COMMUNITY for LGBTQI under age 25 services
Send a text to 838255 for Veterans Crisis Line"""

data = {
    'message': [
        "Hello my phone is +14155551234 and I am here to help you with your medical issue. Also my phone is +12125551234. Hello, My name is Mike and I am 24 years, i'm a male, not female, live in NYC. My email is contactme@gmail.com, I am from Canada, find me in google.com",
        record_multi_line,
    ]
}
rows = [{"message":msg} for msg in data['message']]
df = spark.createDataFrame(rows).cache()

column = "message"
(
    df
    .limit(10)
    # .withColumn(column, F.col(column))
    .withColumn(f"{column}_scrub_udf", scrub_udf(F.col(column)))
    .withColumn(f"{column}_scrub_extended_udf", scrub_extended_udf(payload=F.col(column)))
    .withColumn(f"{column}_scrub_extended_udf_wo_url", scrub_extended_udf(payload=F.col(column), disable_entities=F.lit(["URL"])))
    .withColumn(f"{column}_scrub_extended_udf_w_gender", scrub_extended_udf(payload=F.col(column), enable_entities=F.lit(["GENDER"])))
    ).display()

```