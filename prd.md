Product Requirements Document (PRD)

1. Objective

Build a modular and reproducible ML pipeline to:
	•	Train a PyTorch Lightning tabular autoencoder for anomaly detection on log data (initially using the CSE-CIC-IDS2018 dataset).
	•	Compile trained models to Executorch .pte format for on-device inference on Android.
	•	Build an Android app that dynamically loads models and features from MLflow/Feast using a run ID, performs inference, and reports results back to MLflow.

⸻

2. Coding Standards & Practices
	•	Modularity & Reuse
	•	Feature engineering modules abstracted (transformers interchangeable).
	•	Autoencoder input layers handle dynamic feature vector length.
	•	Hydra configs for experiment setup (datasets, features, model params, infra).
	•	Security & Privacy
	•	Disable telemetry/logging for all libraries (MLflow, PyTorch Lightning, Spark).
	•	Testing
	•	Unit + integration tests for each component (PyTest).
	•	CI/CD with GitHub Actions.
	•	Package Manager
	•	Use uv for reproducible, lockfile-based dependency management.

⸻

3. Development Environment
	•	Cluster & Orchestration
	•	Local: kind (Kubernetes in Docker).
	•	Remote / scalable: Kubeflow pipelines.
	•	Data Versioning & Infra
	•	DVC for dataset versioning.
	•	dbt for transformations.
	•	Iceberg for tabular storage.
	•	Feast (DuckDB + Iceberg) for feature store.
	•	Config
	•	Hydra templates (model configs, data configs, infra configs).
	•	Version control: GitHub.

⸻

4. Data Pipeline

Dataset
	•	Source: CSE-CIC-IDS2018 (S3 public).
	•	Access: AWS CLI with --no-sign-request.

Processing & Quality
	1.	Ingestion
	•	Spark (on K8s) pulls from S3 → Iceberg tables.
	2.	Validation
	•	Pandera + Great Expectations schemas.
	•	Detect anomalies, missing values, drift.
	3.	Feature Engineering
	•	dbt + Spark for transformations.
	•	Store features in Feast (DuckDB + Iceberg backend).
	4.	Versioning
	•	DVC ensures reproducibility of raw → processed → engineered data.

⸻

5. Model Pipeline

Model Architecture
	•	Tabular Autoencoder
	•	Inputs: numerical, binary, categorical.
	•	Modular embeddings for categorical features.
	•	Normalization layers for numeric features.
	•	Torch Lightning training loop.
	•	Training
	•	Hydra to configure experiments.
	•	Loss/metrics: Torchmetrics (MSE, AUC, precision@k, recall@k).
	•	Logging to MLflow (params, metrics, artifacts).
	•	Evaluation
	•	Evidently for drift/fairness monitoring.
	•	Cross-validation if imbalanced.
	•	Export
	•	Torch → Executorch .pte.
	•	Validate parity between PyTorch and PTE inference.
	•	Registry
	•	Save .pte model + metadata into MLflow model registry.

⸻

6. Android Application

UI/UX
	•	Input: MLflow Run ID.
	•	Button: Fetch & run experiment.

Functionality
	1.	Query MLflow tracking server → get model artifacts (pte file).
	2.	Query Feast → retrieve test dataset for run ID.
	3.	Run inference on-device with Executorch.
	4.	Send outputs back to MLflow (via REST API or gRPC).

Implementation
	•	Android Studio project with Kotlin/Java.
	•	Executorch runtime for Android.
	•	Networking: Retrofit/OkHttp for MLflow + Feast queries.
	•	Data preprocessing:
	•	Use custom lightweight preprocessing ops (in Kotlin or Executorch custom-ops).
	•	⚠️ Avoid sklearn preprocessing on Android (not portable).
	•	Alternative: reimplement StandardScaler, LabelEncoder in PyTorch (exportable) or as small Kotlin utilities.

⸻

7. Experiment Tracking
	•	MLflow
	•	Log datasets, configs, metrics, models, evals.
	•	Model registry for managing .pte.
	•	Evidently
	•	Log drift reports to MLflow artifacts.
	•	Torchmetrics
	•	Standardized metrics.

⸻

8. Optimizations & Useful Additions
	•	Optimization for mobile
	•	Quantize model before .pte export (e.g., INT8).
	•	Reduce feature dimensions via PCA or embedding compression.
	•	CI/CD
	•	GitHub Actions:
	•	Run Spark ingestion tests.
	•	Run PyTorch Lightning training.
	•	Export .pte and push to MLflow registry.
	•	Feast ↔ Android optimization
	•	Instead of pulling full test set on-device, allow sampling/batching from Feast.
	•	Android preprocessing
	•	Lightweight: implement in Kotlin.
	•	Alternative: bake preprocessing into PyTorch model (preferred for reproducibility).
	•	Security
	•	Disable telemetry in Spark, Feast, MLflow.
	•	Ensure no user logs leak from Android.

⸻

9. Risks & Alternatives
	•	Sklearn preprocessing on Android
	•	❌ Not portable (Chaquopy too heavy, increases APK size).
	•	✅ Alternative: Implement PyTorch-native StandardScaler/LabelEncoder or Kotlin preprocessing.
	•	Feast direct access from Android
	•	Feast server may not be mobile-friendly.
	•	✅ Alternative: Add a lightweight API gateway (FastAPI) between Android app ↔ Feast/MLflow.
	•	Spark on kind (local K8s)
	•	Limited scalability on laptops.
	•	✅ Alternative: Scale to cloud K8s (EKS, GKE) for full dataset.

⸻

10. Deliverables
	1.	Data Pipeline
	•	Spark ingestion jobs.
	•	dbt transformations.
	•	Feast feature store integration.
	•	DVC versioned datasets.
	2.	Model
	•	Modular PyTorch Lightning autoencoder.
	•	Executorch .pte export.
	•	MLflow tracked experiments.
	3.	Android App
	•	UI for Run ID input.
	•	Fetch model + data.
	•	On-device inference.
	•	Report results back to MLflow.
	4.	Infra
	•	Kind K8s setup for local testing.
	•	Hydra configs for reproducibility.
	•	GitHub Actions for CI/CD.

⸻

⚡ Summary:
The pipeline is feasible as described. The biggest incompatibility is scikit-learn preprocessing on Android — this should be replaced with PyTorch-native or Kotlin implementations. Adding quantization, CI/CD, and an API gateway improves performance and robustness.