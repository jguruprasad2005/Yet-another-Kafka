# Yet-Another-Kafka (YAK)

A custom, distributed message broker built from scratch in Python. This project is a functional implementation of core distributed streaming mechanics, designed to mimic the foundational architecture of Apache Kafka. 


##  System Architecture

![Architecture Diagram](https://github.com/jguruprasad2005/Yet-another-Kafka/blob/main/architecture.png) 


## Core Features
* **Leader Election & Coordination**: Uses Redis to manage leader leases with a Time-To-Live (TTL), ensuring a single source of truth for write operations.
* **Synchronous Replication**: The active Leader synchronously replicates incoming messages to Follower nodes before acknowledging the commit to the Producer.
* **High Water Mark (HWM)**: Maintains cluster consistency by tracking the HWM in Redis, guaranteeing that Consumers only read fully replicated and committed messages.
* **Fault-Tolerant Clients**: Both the Producer and Consumer implement automatic leader discovery, retry logic, and connection timeout handling to survive broker failovers.
* **Persistent Logging**: Brokers append messages to local file-backed logs (`.log`), mapping each message to a sequential offset. 
* **Stateful Consumption**: Consumers track their read position locally via an offset file (`consumer_offset.txt`), allowing them to resume processing seamlessly after a restart.

## Leader Election & Split-Brain Avoidance
To prevent multiple brokers from acting as the leader simultaneously (split-brain), this architecture leverages Redis as a centralized atomic lock manager:
* **Atomic Leader Election**: When brokers initialize or detect a missing leader, they attempt to claim the role using the Redis `SETNX` (SET if Not eXists) command. Because Redis processes commands atomically, even if multiple brokers attempt to claim leadership at the exact same millisecond, only one request will succeed.
* **Fault Tolerance via TTL**: The `leader_lease` in Redis is assigned a 10-second Time-To-Live (TTL). The active leader runs a continuous heartbeat thread to renew this lease multiple times per second. 
* **Partition Recovery**: If the leader crashes, freezes, or experiences a severe network partition, its heartbeat fails. Redis automatically deletes the expired lease, allowing a follower node to immediately detect the vacancy and safely promote itself using `SETNX`.

## Tech Stack
* **Language**: Python 3
* **API Framework**: FastAPI & Uvicorn
* **State & Coordination**: Redis
* **Client Communication**: `requests` library

## Architecture Overview
The system consists of three main operational tiers:
1. **Cluster Coordination (Redis)**: Acts as the centralized brain for the cluster. It holds the `leader_lease` key to dictate which broker is the current leader and tracks the global High Water Mark.
2. **Broker Cluster**: Independent FastAPI servers. The Leader receives `POST /produce` requests, writes to its local log, sends a `POST /internal/replicate` to the Follower, and updates the HWM upon success. 
3. **Clients**: 
    * **Producer**: Periodically generates mock sensor data, identifies the current Leader via Redis, and pushes data to the cluster.
    * **Consumer**: Continuously polls the Leader for new messages starting from its last saved local offset.
