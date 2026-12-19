# Sensor Lakehouse - local workflow on kind
CLUSTER   ?= lakehouse
NS        ?= lakehouse
TAG       ?= 0.1.0
SPARK_IMG := sensor-lakehouse/spark:$(TAG)
SIM_IMG   := sensor-lakehouse/simulator:$(TAG)
DATASET   ?= vibration-anomaly
VERSION   ?= v1
GIT_SHA   := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)

.PHONY: help up cluster images load deploy status wait logs ui gold maintenance export trino \
        smoke test lint validate down clean

help:            ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

up: cluster images load deploy wait  ## Create cluster, build + load images, deploy everything

cluster:         ## Create the kind cluster
	kind get clusters | grep -qx $(CLUSTER) || kind create cluster --config kind/kind-config.yaml

images:          ## Build container images
	docker build -f docker/spark/Dockerfile --build-arg GIT_SHA=$(GIT_SHA) -t $(SPARK_IMG) .
	docker build -f docker/simulator/Dockerfile -t $(SIM_IMG) .

load:            ## Load images into kind (no registry needed)
	kind load docker-image $(SPARK_IMG) --name $(CLUSTER)
	kind load docker-image $(SIM_IMG) --name $(CLUSTER)

deploy:          ## Apply all manifests (kustomize)
	kubectl apply -k k8s/

wait:            ## Wait until core services are ready
	kubectl -n $(NS) rollout status deploy/minio --timeout=300s
	kubectl -n $(NS) rollout status statefulset/kafka --timeout=300s
	kubectl -n $(NS) rollout status deploy/iceberg-rest --timeout=300s
	kubectl -n $(NS) rollout status deploy/lakefs --timeout=300s
	kubectl -n $(NS) rollout status deploy/marquez --timeout=600s
	kubectl -n $(NS) rollout status deploy/trino --timeout=600s
	kubectl -n $(NS) rollout status deploy/spark-streaming-ingest --timeout=600s

status:          ## Show pods and jobs
	kubectl -n $(NS) get pods,jobs,cronjobs,pvc

logs:            ## Tail the streaming job logs
	kubectl -n $(NS) logs -f deploy/spark-streaming-ingest

ui:              ## Port-forward all UIs to localhost
	./scripts/port-forward.sh

gold:            ## Run the gold aggregation now
	kubectl -n $(NS) create job gold-manual-$$(date +%s) --from=cronjob/spark-build-gold

maintenance:     ## Run Iceberg table maintenance now
	kubectl -n $(NS) create job maintenance-manual-$$(date +%s) --from=cronjob/spark-table-maintenance

export:          ## Publish a versioned training dataset: make export DATASET=vibration-anomaly VERSION=v1
	@echo "$(DATASET)-$(VERSION)" | grep -Eq '^[a-z0-9-]+$$' || (echo "DATASET/VERSION must be lowercase a-z0-9-" && exit 1)
	kubectl -n $(NS) delete job export-dataset-$(DATASET)-$(VERSION) --ignore-not-found
	sed -e 's/__DATASET__/$(DATASET)/g' -e 's/__VERSION__/$(VERSION)/g' k8s/jobs/export-dataset-job.yaml | kubectl apply -f -
	kubectl -n $(NS) wait --for=condition=complete --timeout=900s job/export-dataset-$(DATASET)-$(VERSION) || true
	kubectl -n $(NS) logs job/export-dataset-$(DATASET)-$(VERSION) | grep '\[export\]' || true

trino:           ## Open an interactive Trino CLI on the Iceberg catalog
	kubectl -n $(NS) exec -it deploy/trino -- trino --catalog iceberg

smoke:           ## End-to-end checks against the running cluster
	./scripts/smoke_test.sh

test:            ## Unit tests (pyspark tests need Java 17)
	pytest

lint:            ## Ruff lint
	ruff check .

validate:        ## Validate rendered manifests (needs kubeconform)
	kubectl kustomize k8s | kubeconform -strict -summary -ignore-missing-schemas

down:            ## Delete the kind cluster (all data is lost)
	kind delete cluster --name $(CLUSTER)

clean: down
