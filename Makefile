IMAGE ?= todo-producer:latest
NAMESPACE ?= producer
KAFKA_NAMESPACE ?= kafka

.PHONY: build deploy redeploy logs consume undeploy

# Build locally, then load into minikube (the node runs containerd, not docker)
build:
	docker build -t $(IMAGE) .
	minikube image load --overwrite=true $(IMAGE)

deploy: build
	kubectl apply -f k8s/namespace.yaml
	kubectl apply -f k8s/deployment.yaml
	kubectl -n $(NAMESPACE) rollout status deployment/todo-producer --timeout=120s

# Pick up a freshly built image (tag stays :latest, so force a new rollout)
redeploy: build
	kubectl -n $(NAMESPACE) rollout restart deployment/todo-producer
	kubectl -n $(NAMESPACE) rollout status deployment/todo-producer --timeout=120s

logs:
	kubectl -n $(NAMESPACE) logs -f deployment/todo-producer

# Read everything on the test topic (what a consumer would see)
consume:
	kubectl -n $(KAFKA_NAMESPACE) exec -it my-cluster-dual-role-0 -- \
		bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test \
		--from-beginning --property print.key=true --property print.headers=true

undeploy:
	kubectl delete -f k8s/deployment.yaml --ignore-not-found
