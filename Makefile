IMAGE ?= todo-producer:latest
NAMESPACE ?= producer
KAFKA_NAMESPACE ?= kafka

.PHONY: build deploy redeploy logs consume undeploy

# Build locally, then load into minikube (the node runs containerd, not docker)
build:
	docker build -t $(IMAGE) .
	minikube image load --overwrite=true $(IMAGE)

# Do everything: build the image, load it, apply all config, and restart the pod.
# The restart is needed because the tag stays :latest, so apply alone misses code changes.
deploy: build
	kubectl apply -f k8s/namespace.yaml
	kubectl apply -f k8s/deployment.yaml
	kubectl -n $(NAMESPACE) rollout restart deployment/todo-producer
	kubectl -n $(NAMESPACE) rollout status deployment/todo-producer --timeout=120s

# Same as deploy, kept for convenience
redeploy: deploy

logs:
	kubectl -n $(NAMESPACE) logs -f deployment/todo-producer

# Read everything on the todo topic (what a consumer would see)
consume:
	kubectl -n $(KAFKA_NAMESPACE) exec -it cluster-dual-role-0 -- \
		bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic todo \
		--from-beginning --property print.key=true --property print.headers=true

undeploy:
	kubectl delete -f k8s/deployment.yaml --ignore-not-found
