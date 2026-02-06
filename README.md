# Flink Enrichment Job

A standalone Apache Flink job that enriches flight events before they reach Temporal workflows in the `temporal-jetstream` application.

## Overview

This job consumes raw flight events from Kafka, enriches them with calculated fields, and publishes the enriched events for downstream processing.

```
External Systems (Gate, Crew, Weather)
        |
   [raw-flight-events topic]
        |
   Flink Enrichment Job  <-- This project
        |                  - Adds estimatedDelay
        |                  - Calculates riskScore
        |                  - Adds enrichedTimestamp
        |
   [flight-events topic]
        |
   temporal-jetstream (Temporal Workflows)
```

## Prerequisites

- Java 21
- Apache Flink 1.19.1 (cluster or local)
- Apache Kafka running on `localhost:9092`
- Kafka topics: `raw-flight-events` (input), `flight-events` (output)

## Building

Build the fat JAR for Flink cluster submission:

```bash
mvn clean package -Plocal
```

This produces `target/flink-enrichment-job.jar`.

**Note:** The `-Plocal` profile includes Flink dependencies needed for compilation. These are marked as `provided` scope (supplied by Flink cluster at runtime) but needed during the build.

## Running

### Option 1: Submit to Flink Cluster

```bash
# Start Flink cluster (if using Homebrew)
start-flink

# Submit the job
flink run -c com.temporal.flink.FlinkEnrichmentJob target/flink-enrichment-job.jar

# Verify job is running
flink list

# View Flink Web UI
open http://localhost:8081
```

### Option 2: Run Locally (Embedded)

```bash
./start-flink-job.sh
```

Or:

```bash
mvn -Plocal compile exec:java -Dexec.mainClass="com.temporal.flink.FlinkEnrichmentJob"
```

## Testing

Run unit tests:

```bash
mvn test
```

All 7 tests verify the enrichment logic:
- Delay event enrichment
- High/Medium/Low risk score calculation
- Gate change events (no delay)
- Malformed data handling
- Null data handling
- Risk score threshold boundaries

## Enrichment Logic

### Estimated Delay

For `DELAY_ANNOUNCED` events, extracts `delayMinutes` from the event data. For all other events, defaults to 0.

### Risk Score

Based on estimated delay:
- `> 60 minutes` → **HIGH**
- `> 30 minutes` → **MEDIUM**
- `<= 30 minutes` → **LOW**

### Event Schema

**Input (raw-flight-events):**
```json
{
  "eventType": "DELAY_ANNOUNCED",
  "flightNumber": "AA1234",
  "flightDate": "2026-01-27",
  "data": "{\"delayMinutes\":45}"
}
```

**Output (flight-events):**
```json
{
  "eventType": "DELAY_ANNOUNCED",
  "flightNumber": "AA1234",
  "flightDate": "2026-01-27",
  "data": "{\"delayMinutes\":45}",
  "estimatedDelay": 45,
  "riskScore": "MEDIUM",
  "enrichedTimestamp": "2026-01-27T10:30:00"
}
```

## Integration with temporal-jetstream

This project is a companion to [temporal-jetstream](../temporal-jetstream). The enriched events produced by this Flink job are consumed by the Spring Boot application and used to signal Temporal workflows.

## Managing the Job

```bash
# List running jobs
flink list

# Cancel a job
flink cancel <job-id>

# Stop Flink cluster
stop-flink
```

## Configuration

Default Kafka settings (hardcoded for demo purposes):
- Bootstrap servers: `localhost:9092`
- Input topic: `raw-flight-events`
- Output topic: `flight-events`
- Consumer group: `flink-enrichment-consumer`

For production, these should be externalized to configuration files or environment variables.
