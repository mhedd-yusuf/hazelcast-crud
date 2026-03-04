# Hazelcast CRUD Application

A Spring Boot application that demonstrates CRUD operations using Hazelcast as a distributed in-memory cache.

---

## Prerequisites

Before running this application, ensure you have the following installed:

- **Java 17 or higher** (Java 21+ recommended)
  ```bash
  java -version
  ```

- **Docker and Docker Compose**
  ```bash
  docker --version
  docker-compose --version
  ```

- **curl** (for testing REST endpoints)
  ```bash
  curl --version
  ```

---

## Project Structure

```
hazelcast-crud/
├── docker-compose.yml              # Hazelcast cluster + Management Center
├── build.gradle                    # Gradle dependencies and config
├── settings.gradle
├── .gitignore
├── HAZELCAST.md                    # Comprehensive Hazelcast guide
└── src/main/java/com/example/hazelcastcrud/
    ├── HazelcastCrudApplication.java
    ├── config/
    │   └── HazelcastClientConfig.java    # Client connection to Hazelcast
    ├── model/
    │   └── Item.java                     # Data model
    ├── service/
    │   └── CacheService.java             # CRUD business logic
    └── controller/
        └── CacheController.java          # REST API endpoints
```

---

## Quick Start

### 1. Start Hazelcast Cluster

Start Hazelcast server and Management Center using Docker Compose:

```bash
docker-compose up -d
```

This starts two containers:

| Container | Port | Purpose |
|-----------|------|---------|
| `hazelcast` | 5701 | Hazelcast cluster node (data storage) |
| `hazelcast-mc` | 8080 | Management Center (web UI) |

Verify containers are running:

```bash
docker-compose ps
```

You should see:

```
NAME              IMAGE                              STATUS
hazelcast         hazelcast/hazelcast:5.3.6         Up
hazelcast-mc      hazelcast/management-center:5.3.3 Up
```

**View logs:**

```bash
docker-compose logs -f hazelcast
```

Wait for the message: `Members {size:1, ver:1} [...]` – this means the cluster is ready.

---

### 2. Run the Spring Boot Application

#### Option A: Using Gradle Wrapper (Recommended)

```bash
./gradlew bootRun
```

#### Option B: Build and run the JAR

```bash
./gradlew clean build
java -jar build/libs/hazelcast-crud-0.0.1-SNAPSHOT.jar
```

#### Option C: From your IDE

Open the project in IntelliJ IDEA / Eclipse / VS Code and run:
```
HazelcastCrudApplication.java
```

**Application startup:**

The app listens on **port 8081** (to avoid conflict with Management Center on 8080).

You should see:

```
Started HazelcastCrudApplication in X.XXX seconds
```

---

### 3. Test the API

#### CREATE – Add a new item

```bash
curl -X POST http://localhost:8081/api/cache/item1 \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Laptop",
    "description": "Dell XPS 15"
  }' | jq
```

**Response:**

```json
{
  "id": "item1",
  "name": "Laptop",
  "description": "Dell XPS 15",
  "createdAt": "2026-02-20T10:30:00",
  "updatedAt": "2026-02-20T10:30:00"
}
```

#### READ – Get a single item

```bash
curl http://localhost:8081/api/cache/item1 | jq
```

#### READ ALL – Get all items

```bash
curl http://localhost:8081/api/cache | jq
```

**Response:**

```json
{
  "item1": {
    "id": "item1",
    "name": "Laptop",
    "description": "Dell XPS 15",
    ...
  }
}
```

#### UPDATE – Modify an existing item

```bash
curl -X PUT http://localhost:8081/api/cache/item1 \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Laptop Pro",
    "description": "Dell XPS 15 - 32GB RAM"
  }' | jq
```

Notice the `updatedAt` timestamp changes but `createdAt` stays the same.

#### DELETE – Remove a single item

```bash
curl -X DELETE http://localhost:8081/api/cache/item1
```

**Response:**

```
Deleted key: item1
```

#### DELETE ALL – Clear the entire cache

```bash
curl -X DELETE http://localhost:8081/api/cache
```

**Response:**

```
All entries deleted.
```

---

### 4. View Data in Management Center

Open your browser and navigate to:

```
http://localhost:8080
```

**First-time setup:**

1. Create a username and password (stored locally, for dev only).
2. The cluster `dev` is pre-configured and auto-connects.

**Browse cached data:**

1. Go to **Storage → Maps**.
2. Click on the **items** map.
3. Click **Browse** to see all keys and values stored by the application.
4. You can filter, search, and inspect individual entries.

**Other useful views:**

- **Cluster → Members**: CPU, memory, network usage of the Hazelcast node.
- **Clients**: See your Spring Boot app listed as a connected client.
- **SQL Browser**: Run SQL queries against the `items` map.

---

## API Reference

### Base URL

```
http://localhost:8081/api/cache
```

### Endpoints

| Method | Path | Description | Request Body |
|--------|------|-------------|--------------|
| `POST` | `/{key}` | Create a new item | `{ "name": "...", "description": "..." }` |
| `GET` | `/{key}` | Get item by key | - |
| `GET` | `/` | Get all items | - |
| `PUT` | `/{key}` | Update existing item | `{ "name": "...", "description": "..." }` |
| `DELETE` | `/{key}` | Delete item by key | - |
| `DELETE` | `/` | Delete all items | - |

### Response Codes

| Code | Meaning |
|------|---------|
| `200 OK` | Successful GET, PUT, or DELETE |
| `201 Created` | Item created successfully |
| `404 Not Found` | Key doesn't exist (on GET, PUT, or DELETE) |
| `409 Conflict` | Key already exists (on POST) |

---

## Configuration

### Application Properties

Located in `src/main/resources/application.properties`:

```properties
# Server port
server.port=8081

# Hazelcast client settings
hazelcast.client.address=localhost:5701
hazelcast.cluster.name=dev
```

**Override via environment variables:**

```bash
export HAZELCAST_CLIENT_ADDRESS=192.168.1.100:5701
./gradlew bootRun
```

**Override via command line:**

```bash
./gradlew bootRun --args='--hazelcast.client.address=192.168.1.100:5701'
```

### Docker Compose Configuration

Located in `docker-compose.yml`:

```yaml
environment:
  - HZ_CLUSTERNAME=dev      # Must match hazelcast.cluster.name
```

If you change the cluster name in `application.properties`, also change it in `docker-compose.yml`.

---

## Troubleshooting

### Application fails to connect to Hazelcast

**Error:**

```
Unable to connect to any cluster.
```

**Solutions:**

1. Verify Hazelcast container is running:
   ```bash
   docker-compose ps
   ```

2. Check Hazelcast logs:
   ```bash
   docker-compose logs hazelcast
   ```

3. Verify port 5701 is accessible:
   ```bash
   nc -zv localhost 5701
   ```

4. Ensure cluster names match in `application.properties` and `docker-compose.yml`.

---

### Management Center shows "No clusters available"

**Solutions:**

1. Restart Management Center:
   ```bash
   docker-compose restart management-center
   ```

2. Verify environment variables in `docker-compose.yml`:
   ```yaml
   MC_DEFAULT_CLUSTER=dev
   MC_DEFAULT_CLUSTER_MEMBERS=hazelcast:5701
   ```

3. Manually add cluster in the UI: **Add Cluster → Member Addresses: `hazelcast:5701`**.

---

### Port conflicts

**Error:**

```
Port 8080 (or 5701 or 8081) is already in use
```

**Solutions:**

1. Find the process using the port:
   ```bash
   lsof -i :8080
   ```

2. Stop the conflicting process or change ports in configuration files.

3. Change Spring Boot port in `application.properties`:
   ```properties
   server.port=9090
   ```

4. Change Docker ports in `docker-compose.yml`:
   ```yaml
   ports:
     - "9080:8080"  # Access MC on localhost:9080
   ```

---

### Gradle build fails with "Unsupported class file major version"

**Error:**

```
Unsupported class file major version 67
```

**Solution:**

Use Java 17 or higher. Set `JAVA_HOME`:

```bash
export JAVA_HOME=/path/to/java17
./gradlew clean build
```

On macOS with multiple JDKs:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
./gradlew clean build
```

---

## Stopping the Application

### Stop Spring Boot

Press `Ctrl+C` in the terminal where `./gradlew bootRun` is running.

### Stop Hazelcast and Management Center

```bash
docker-compose down
```

**Remove data volumes (clean slate):**

```bash
docker-compose down -v
```

---

## Advanced Usage

### Adding TTL (Time-to-Live)

Modify `CacheService.java`:

```java
// Entry expires after 60 seconds
map.put(key, item, 60, TimeUnit.SECONDS);
```

### Querying the cache

Use SQL in Management Center's SQL Browser:

```sql
SELECT * FROM items WHERE this.name LIKE 'Laptop%'
```

Or use the Hazelcast API in code:

```java
Collection<Item> results = map.values(
    Predicates.like("name", "Laptop%")
);
```

### Running multiple Hazelcast members

Scale the cluster to 3 nodes:

```bash
docker-compose up -d --scale hazelcast=3
```

Management Center will show all 3 members. Data is automatically redistributed across them.

---

## Learn More

- **[HAZELCAST.md](HAZELCAST.md)** – Comprehensive guide to Hazelcast concepts, API, and best practices.
- [Hazelcast Documentation](https://docs.hazelcast.com/)
- [Spring Boot with Hazelcast](https://spring.io/guides/gs/caching/)
- [Hazelcast GitHub](https://github.com/hazelcast/hazelcast)

---

## License

This is a demonstration project for educational purposes.
