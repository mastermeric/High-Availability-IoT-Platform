
# High-Availability IoT Platform | On-Premises & Cloud-Native Architecture 

A self-hosted, cloud-native IoT reference architecture designed to handle 10M+ events/day, with resilient event processing, automated failover, and high-throughput telemetry ingestion.


## 🧭 Core Capabilities

- High Availability: Kubernetes-based service orchestration and automated failover.
- Event-Driven Architecture: Transactional Outbox, Projection Workers, and batch processing.
- Backpressure Management: Backlog draining, consumer saturation analysis, and controlled recovery.
- IoT Resilience: Offline buffering, reconnection storm handling, and retry strategies.
- Database Reliability: PostgreSQL HA with CloudNativePG, replication, and automated failover.
- Infrastructure Automation: Terraform, Ansible, Argo CD, and GitOps.
- Observability: Prometheus, Grafana, centralized logging, and operational alerting.

## ⚙️ Engineering Objectives

- Sustain high-volume telemetry ingestion.
- Minimize data loss during infrastructure failures.
- Optimize database throughput and resource utilization.
- Validate system behavior under sustained load and failure scenarios.

2. Failure & Recovery Scenarios
- Application Pod Failure	=> Automated rescheduling and traffic redistribution
- Kubernetes Node Failure	=> Workload recovery on surviving nodes
- PostgreSQL Primary Failure	=> 	CNPG automated failover
- Network Disconnection	=> 	Edge buffering and store-and-forward recovery
- Reconnection Storm	=> 	Randomized reconnect delays and controlled ingestion
- Consumer Saturation	=> 	Backpressure management and batch processing
- Worker Interruption	=> 	Retry mechanisms and idempotent processing
- Database Outage	=> 	Pending event recovery and controlled backlog draining

## System Architecture

<img width="639" height="823" alt="mimari-1" src="https://github.com/user-attachments/assets/422c78ba-ca3f-467d-badb-e302b30491e2" />

## This is me during the tests :)
<img width="1478" height="1064" alt="Arge-3" src="https://github.com/user-attachments/assets/cf4de247-ce5e-426c-ba88-d1318aaf8fb9" />
