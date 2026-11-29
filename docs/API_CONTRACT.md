# SyncFlow API Contract

## 1. Overview

- **Project:** SyncFlow
- **Purpose:** Real-time Change Data Capture (CDC) and initial snapshot synchronization between PostgreSQL databases.
- **Base URL:** `http://localhost:8080`
- **API Prefix:** `/api/sync`
- **Protocol:** HTTP/1.1
- **Data Format:** JSON (`application/json`)

---

## 2. Sync Status

### GET `/api/sync/status`

**Purpose:** Return the current service operational state and database connection status.

**Request Body:** None

**HTTP Status:** `200 OK`

**Response Example:**

```json
{
  "service": "SyncFlow",
  "status": "RUNNING",
  "connectionStatus": "CONNECTED"
}
```

**Response Fields:**

| Field | Type | Allowed Values | Description |
|---|---|---|---|
| `service` | String | `"SyncFlow"` | Name of the service |
| `status` | String | `"RUNNING"`, `"STOPPED"` | Indicates whether the CDC streaming engine is active |
| `connectionStatus` | String | `"CONNECTED"`, `"DISCONNECTED"` | Database connectivity status |

---

## 3. Start Synchronization

### POST `/api/sync/start`

**Purpose:** Request the CDC engine to start continuous streaming replication from the configured replication slot.

**Request Body:** None

**HTTP Status:** `200 OK`

**Response (Engine Start Requested):**

```json
{
  "message": "CDC engine start requested"
}
```

**Response (Already Running):**

```json
{
  "message": "SyncFlow is already running"
}
```

**Execution Semantics:** Asynchronous. The endpoint triggers the CDC worker thread and returns immediately. Subsequent verification should be performed via `GET /api/sync/status`.

---

## 4. Initial Snapshot Bootstrap

### POST `/api/sync/bootstrap`

**Purpose:** Initiate a zero-downtime initial snapshot that copies all existing table rows from the source database to the target database in dependency order, then seamlessly transitions into continuous CDC streaming.

**Request Headers:** `Content-Type: application/json`

**Request Body (Optional):** Key-value mapping of source tables to target tables.

```json
{
  "departments": "departments",
  "employees": "employees"
}
```

*Note: If the request body is omitted or empty (`{}`), the service defaults to the pre-configured e-commerce schema in dependency order: `customers`, `products`, `orders`, `order_items`, `payments`.*

**HTTP Status: `200 OK` (Bootstrap Initiated)**

```json
{
  "status": "STARTED",
  "message": "Bootstrap snapshot initiated. Existing source rows will be copied to target, then CDC will stream ongoing changes.",
  "tables": [
    "departments",
    "employees"
  ]
}
```

**HTTP Status: `400 Bad Request` (Conflict)**

Returned when the CDC engine is already active.

```json
{
  "status": "ERROR",
  "message": "SyncFlow is already running. Stop CDC before running bootstrap."
}
```

**Execution Semantics:** Asynchronous. The snapshot execution is offloaded to a dedicated background worker (`SyncFlow-Bootstrap-Thread`) to avoid client HTTP timeouts during large dataset transfers.

---

## 5. Stop Synchronization

### POST `/api/sync/stop`

**Purpose:** Signal the CDC engine to stop consuming replication events, flush pending writes, and disconnect replication connections cleanly.

**Request Body:** None

**HTTP Status:** `200 OK`

**Response Example:**

```json
{
  "message": "CDC engine stop requested"
}
```

---

## 6. Synchronization Progress

### GET `/api/sync/progress`

**Purpose:** Return event processing metrics recorded by the progress tracker.

**Request Body:** None

**HTTP Status:** `200 OK`

**Response Fields:**

| Field | Type | Description |
|---|---|---|
| `totalEvents` | Long | Total number of CDC events received from the replication slot |
| `successfulEvents` | Long | Number of events committed to the target database |
| `failedEvents` | Long | Number of events that failed during processing or write |
| `successRatePercent` | Double | Percentage of successfully processed events |

**Response Example:**

```json
{
  "totalEvents": 100,
  "successfulEvents": 95,
  "failedEvents": 5,
  "successRatePercent": 95.0
}
```

**Calculation:**
- `successRatePercent = (successfulEvents / totalEvents) * 100`
- Returns `0.0` when `totalEvents` equals zero.

---

## 7. Replication Lag

### GET `/api/sync/lag`

**Purpose:** Return current replication lag metrics and alert threshold status.

**Request Body:** None

**HTTP Status:** `200 OK`

**Response Fields:**

| Field | Type | Description |
|---|---|---|
| `lagMillis` | Long | Difference between source commit timestamp and current time in milliseconds |
| `lagSeconds` | Double | Current lag converted to seconds (`lagMillis / 1000.0`) |
| `alertRequired` | Boolean | `true` when `lagMillis` exceeds `alertThresholdMillis`, else `false` |
| `alertThresholdMillis` | Long | Configured threshold for lag alerting (default: `300000` ms / 5 minutes) |

**Response Example:**

```json
{
  "lagMillis": 12,
  "lagSeconds": 0.012,
  "alertRequired": false,
  "alertThresholdMillis": 300000
}
```

---

## 8. Recent CDC Events

### GET `/api/sync/events`

**Purpose:** Retrieve the most recent CDC change events held in the in-memory circular buffer.

**Request Body:** None

**HTTP Status:** `200 OK`

**Buffer Characteristics:**
- Fixed in-memory capacity of 100 events.
- Eviction policy: First-In-First-Out (FIFO) when capacity is reached.
- Return ordering: Oldest to newest among currently buffered events.

**Response Fields:**

| Field | Type | Description |
|---|---|---|
| `count` | Integer | Total count of events currently returned in the array |
| `events` | Array | Ordered collection of change event objects |

**Change Event Object Fields:**

| Field | Type | Description |
|---|---|---|
| `tableName` | String | Target table name affected by the mutation |
| `operation` | String | Operation type: `INSERT`, `UPDATE`, or `DELETE` |
| `data` | Object | Current/new row column-value pairs |
| `oldData` | Object or null | Previous row column-value pairs (available on updates/deletes when replica identity allows) |
| `lsn` | String | PostgreSQL Log Sequence Number associated with the event |
| `timestamp` | String | ISO-8601 formatted timestamp of the change event |

**Response Example:**

```json
{
  "count": 1,
  "events": [
    {
      "tableName": "customers",
      "operation": "INSERT",
      "data": {
        "customer_id": 1,
        "name": "Aarav Sharma",
        "email": "aarav.sharma@gmail.com",
        "phone": "9876543210"
      },
      "oldData": null,
      "lsn": "0/16B6C50",
      "timestamp": "2026-11-29T10:30:00"
    }
  ]
}
```

---

## 9. Execution Model and Error Handling

### Asynchronous versus Synchronous Operations
- **Read Endpoints (`/status`, `/progress`, `/lag`, `/events`):** Synchronous operations backed by thread-safe, in-memory atomic monitors. Return `200 OK` in constant time (`O(1)`).
- **Execution Endpoints (`/start`, `/stop`, `/bootstrap`):** Asynchronous invocations. Returns acknowledge that the lifecycle transition was triggered.

### HTTP Error Status Codes
- `200 OK`: Successful synchronous lookup or acknowledged lifecycle transition.
- `400 Bad Request`: Invalid lifecycle state (for example, attempting to invoke `/bootstrap` while the replication engine is already in `RUNNING` status).
- `500 Internal Server Error`: Unhandled application context errors.

### Failure Handling
- **Database Disconnection:** If the source database connection drops, `connectionStatus` transitions to `"DISCONNECTED"` and the engine triggers automatic reconnection retry loops.
- **Preflight Validation Failures:** In `/bootstrap`, failures during preflight checks (such as insufficient slot capacity, missing publications, non-empty target tables, or incompatible schemas) abort the snapshot before any data truncation or replication slot creation occurs, outputting structured check logs.

  ## 10. Endpoint Quick Reference

| Method | Endpoint | Description | Execution Type | Success Code | Error Code |
|---|---|---|---|---|---|
| `GET` | `/api/sync/status` | Returns engine state and connection health | Synchronous | `200 OK` | `500 Internal Server Error` |
| `POST` | `/api/sync/start` | Starts continuous CDC streaming replication | Asynchronous | `200 OK` | `500 Internal Server Error` |
| `POST` | `/api/sync/bootstrap` | Copies snapshot data then starts CDC | Asynchronous | `200 OK` | `400 Bad Request` |
| `POST` | `/api/sync/stop` | Halts CDC engine and disconnects replication | Synchronous | `200 OK` | `500 Internal Server Error` |
| `GET` | `/api/sync/progress` | Fetches replication event metrics | Synchronous | `200 OK` | `500 Internal Server Error` |
| `GET` | `/api/sync/lag` | Fetches replication lag and alert threshold | Synchronous | `200 OK` | `500 Internal Server Error` |
| `GET` | `/api/sync/events` | Fetches recent events from memory buffer | Synchronous | `200 OK` | `500 Internal Server Error` |

---

## 11. CLI Commands to REST API Mapping

SyncFlow provides an interactive CLI built with Picocli that interacts directly with these HTTP endpoints via `ApiClient`:

| CLI Command | Target HTTP Endpoint | HTTP Method | Payload / Arguments |
|---|---|---|---|
| `.\gradlew cli --args="status"` | `/api/sync/status` | `GET` | None |
| `.\gradlew cli --args="start"` | `/api/sync/start` | `POST` | None |
| `.\gradlew cli --args="bootstrap"` | `/api/sync/bootstrap` | `POST` | `{}` (Default e-commerce tables) |
| `.\gradlew cli --args="bootstrap -t <table>"` | `/api/sync/bootstrap` | `POST` | `{"table1":"table1", "table2":"table2"}` |
| `.\gradlew cli --args="stop"` | `/api/sync/stop` | `POST` | None |
| `.\gradlew cli --args="progress"` | `/api/sync/progress` | `GET` | None |
| `.\gradlew cli --args="lag"` | `/api/sync/lag` | `GET` | None |
| `.\gradlew cli --args="events"` | `/api/sync/events` | `GET` | None |

---

## 12. Invocation Examples

### 12.1. PowerShell Invocations

#### Check SyncFlow Status:
```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/sync/status" -Method GET
```

#### Trigger Custom Table Snapshot Bootstrap:
```powershell
$body = '{"departments":"departments","employees":"employees"}'
Invoke-RestMethod -Uri "http://localhost:8080/api/sync/bootstrap" -Method POST -ContentType "application/json" -Body $body
```

#### Trigger Default E-Commerce Bootstrap:
```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/sync/bootstrap" -Method POST -ContentType "application/json" -Body "{}"
```

#### Monitor Replication Lag:
```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/sync/lag" -Method GET
```

#### Inspect Buffered Change Events:
```powershell
(Invoke-RestMethod -Uri "http://localhost:8080/api/sync/events" -Method GET).events | Format-Table -AutoSize
```

#### Stop CDC Engine:
```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/sync/stop" -Method POST
```

---

### 12.2. cURL Invocations

#### Check Health and Status:
```bash
curl -X GET http://localhost:8080/api/sync/status
```

#### Start Initial Snapshot Bootstrap:
```bash
curl -X POST http://localhost:8080/api/sync/bootstrap \
  -H "Content-Type: application/json" \
  -d '{"departments":"departments","employees":"employees"}'
```

#### Start Raw CDC Streaming:
```bash
curl -X POST http://localhost:8080/api/sync/start
```

#### Fetch Progress Metrics:
```bash
curl -X GET http://localhost:8080/api/sync/progress
```

#### Stop Engine:
```bash
curl -X POST http://localhost:8080/api/sync/stop
```
