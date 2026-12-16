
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

## 🧭 Failure & Recovery Scenarios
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
<img width="739" height="532" alt="Arge-3" src="https://github.com/user-attachments/assets/cf4de247-ce5e-426c-ba88-d1318aaf8fb9" />

## These are Edge Gateways
<img width="436" height="634" alt="arge5" src="https://github.com/user-attachments/assets/49fab65d-1b43-42bd-9cd4-6ec5a04bb4a2" />

## This is the test apartment with lots of Actuators/ Edge Devices
<img width="1984" height="1487" alt="IMG_20200514_093619" src="https://github.com/user-attachments/assets/3443b0db-4550-429b-ba87-e4d5234a2cfa" />

