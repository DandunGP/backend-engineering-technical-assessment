.PHONY: infra-up run-all demo-sc1 demo-sc2 demo-sc3 demo-sc4 demo-sc5

infra-up:
	@echo "Starting infra"
	docker compose up -d
	@echo "Readyy!"
	@echo "Kafka UI : http://localhost:8090"

run-all:
	@echo "Starting App"
	go run cmd/api/main.go & \
	go run cmd/consumer/main.go & \
	go run cmd/outbox-worker/main.go & \
	wait

demo-sc1:
	@echo "Section 1"
	@echo "API: POST /demo/race-condition"
	@curl -s -X POST http://localhost:8080/demo/race-condition | python3 -m json.tool 2>/dev/null || curl -s -X POST http://localhost:8080/demo/race-condition
	@echo "Done"

demo-sc2:
	@echo "Section 2"
	@echo "API: POST /demo/high-traffic-processing"
	@curl -s -X POST http://localhost:8080/demo/high-traffic-processing | python3 -m json.tool 2>/dev/null || curl -s -X POST http://localhost:8080/demo/high-traffic-processing
	@echo "Done"

demo-sc3:
	@echo "Section 3"
	@echo "API: POST /demo/external-api-integration"
	@curl -s -X POST http://localhost:8080/demo/external-api-integration | python3 -m json.tool 2>/dev/null || curl -s -X POST http://localhost:8080/demo/external-api-integration
	@echo "Done"

demo-sc4:
	@echo "Section 4"
	@echo "API: POST /demo/duplicate-request"
	@curl -s -X POST http://localhost:8080/demo/duplicate-request | python3 -m json.tool 2>/dev/null || curl -s -X POST http://localhost:8080/demo/duplicate-request
	@echo "Done"

demo-sc5:
	@echo "Section 5"
	@echo "API: POST /demo/data-synchronization"
	@curl -s -X POST http://localhost:8080/demo/data-synchronization | python3 -m json.tool 2>/dev/null || curl -s -X POST http://localhost:8080/demo/data-synchronization
	@echo "Done"
