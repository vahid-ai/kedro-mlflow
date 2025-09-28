Create a product requirements document for completing the following project and objective. Propose any optimizations or useful additions and if something is incompatible or doesnt work propose an alternate solution:

I am a machine learning researcher and developer working on running machine learning models on Android phones for cybersecurity. The model is a tabular autoencoder in pytorch and pytorch lightning that will inference android logs for anomaly detection. The model will then be compiled to a pte file using the Executorch library and run on an android phone or emulator. 

Coding Standards and Practices:
- Make the code as modular and resuable as possible. This includes being able to easily switch out feature engineering methods for features and making pytorch code flexible and modular to handle new input features and types and new input vector length.
- Disable all telemetry and logging for any libraries or frameworks

Dev Environment:
- kind kubernetes
- use uv as a package manager

## Machine Learning

Dataset:
Use the open aws s3 dataset called A Realistic Cyber Defense Dataset (CSE-CIC-IDS2018). Even though its not specific to android it can still be used for testing and building the pipeline for dev purposes.

Here are the details for the aws s3 datasest:

Resource type
S3 Bucket
Amazon Resource Name (ARN)

arn:aws:s3:::cse-cic-ids2018
AWS Region
ca-central-1
AWS CLI Access (No AWS account required)

aws s3 ls --no-sign-request s3://cse-cic-ids2018/

Data Engineering and Quality:
- Pandera, Pydantic
- Great Expectations
- Spark on Kubernetes with iceberg
- Feast Feature Store with DuckDB and Iceberg
- dbt
- DVC for data versioning 

Config:
- hydra templates
- kubeflow

Model:
- Tabular autoencoder -> numerical, binary and categorical features
- Pytorch and pytorch lightning

Tracking, Metrics and Evals:
- MLFlow
- Torchmetrics
- Evidently

Everything should run trough and be tracked by an MLflow experiment and run. Data will flow from azure blob storage into the feast feature store. Then data processing and transformations will be done on the raw data including feature engineering, selection, extraction and derivation using spark, dbt, great expectations and any other needed tools or libraries. A training, validation, and testing dataset will be created from this as a view. EDA will be done on this training data to evaluate if its good for use in the ml model including checking the distribution, if the data is imbalanced etc and any other additional appropiate ML methods and if necessary will do the required additional transformations or changes including sampling methods, cross-validation etc. This will all be tracked by mlflow using feast and dvc. The model will then be trained and tested with metrics logged and tested. The model will then be exported to pte using executorch and will be tested and logged to ensure the outputs are the same, and saved in the model registry. The android app should be an input field and a button. When you enter the mlflow run id into the input field and press submit, the android app will query the feast server and get the test data for that run as well as the pte weights. It will then inference the pte executorch model with the test data on-device and send the results back to mlflow to be logged.

