# Hazelcast – Complete Reference Guide

---

## Table of Contents

1. [What is Hazelcast?](#1-what-is-hazelcast)
2. [Core Concepts](#2-core-concepts)
   - Cluster
   - Member
   - Client
   - Partition
   - Near Cache
3. [Deployment Modes](#3-deployment-modes)
4. [Distributed Data Structures](#4-distributed-data-structures)
   - IMap
   - IQueue
   - ISet / IList
   - ITopic
   - ReplicatedMap
5. [The Hazelcast API](#5-the-hazelcast-api)
6. [Entry Lifecycle – TTL and Eviction](#6-entry-lifecycle--ttl-and-eviction)
7. [Querying and Indexing](#7-querying-and-indexing)
8. [Listeners and Events](#8-listeners-and-events)
9. [Distributed Locking](#9-distributed-locking)
10. [Serialization](#10-serialization)
11. [Persistence](#11-persistence)
12. [Management Center](#12-management-center)
13. [Spring Boot Integration](#13-spring-boot-integration)
14. [Glossary](#14-glossary)

---

## 1. What is Hazelcast?

Hazelcast is an open-source **in-memory data grid (IMDG)** and **stream-processing platform** written in Java.

In plain terms:
- It keeps data in RAM across multiple machines so reads and writes are orders of magnitude faster than a database.
- It automatically spreads (shards) data across every machine in the cluster, so no single machine holds everything.
- If a machine crashes, Hazelcast automatically recovers the data it held from backup copies on other machines.
- Applications talk to the cluster through a familiar Java collections API (Map, Queue, Set, List, …).

### When should you use Hazelcast?

| Problem | How Hazelcast helps |
|---|---|
| Session storage for a stateless app | Store HTTP sessions in a shared IMap |
| Database query results are slow | Cache results in IMap with a TTL |
| Rate limiting / counting across instances | Shared atomic counter (`IAtomicLong`) |
| Work queue shared between microservices | Distributed `IQueue` |
| Pub/Sub messaging without a broker | `ITopic` |
| Distributed locking | `FencedLock` / `ILock` |
| Real-time streaming | Hazelcast Jet (built-in pipeline engine) |

---

## 2. Core Concepts

### Cluster

A **cluster** is a group of Hazelcast processes (called members) that discover each other and cooperate as a single logical system.

```
  ┌──────────┐   ┌──────────┐   ┌──────────┐
  │ Member A │◄──►│ Member B │◄──►│ Member C │
  └──────────┘   └──────────┘   └──────────┘
        ▲               ▲               ▲
        └───────────────┼───────────────┘
                  One Cluster
```

- Every member knows about every other member.
- All members with the **same cluster name** form one cluster.
- The cluster name is set via `HZ_CLUSTERNAME` (env var) or `hazelcast.xml`.

### Member (Server Node)

A **member** is a JVM process that:
- Owns a slice of the cluster's data (its partitions).
- Participates in cluster-wide operations (migrations, backups, leader election).
- Can also serve as a compute node for distributed tasks.

Members communicate with each other over TCP/IP (default port **5701**).

#### Can multiple members run on the same machine?

**Yes!** You can run multiple members on the same physical machine – they're just separate JVM processes.

**Same machine (multiple JVMs):**
```
Machine A
├── Member 1 (port 5701) – owns partitions [0-90]
├── Member 2 (port 5702) – owns partitions [91-180]
└── Member 3 (port 5703) – owns partitions [181-270]
```

**Different machines (recommended for production):**
```
Machine A                Machine B                Machine C
└── Member 1 (5701)      └── Member 2 (5701)      └── Member 3 (5701)
    owns [0-90]              owns [91-180]            owns [181-270]
```

**Why separate machines in production?**

| Scenario | Same Machine | Separate Machines |
|---|---|---|
| **Machine crashes** | All members die → full cluster failure | Only 1 member dies → cluster survives |
| **Memory pressure** | Members compete for RAM → swapping/OOM | Each member has dedicated resources |
| **CPU load** | Members compete for CPU → slower operations | Each member has dedicated CPU cores |
| **Network failure** | If machine loses network, entire cluster unreachable | Only 1 member unreachable |
| **Power outage** | All members go down | Only 1 datacenter/rack affected |

**When same-machine is OK:**
- Local development (exactly what this project does in Docker)
- Testing environments
- Single-machine deployments where high availability isn't critical
- Proof-of-concept demos

**Production best practice:** 1 member per machine, spread across multiple physical hosts or availability zones.

#### The Member-Cluster Relationship: A Technical Deep Dive

**Critical concept: A cluster is NOT a separate process you start.**

A **cluster** is a **logical grouping** that emerges automatically when multiple members discover each other.

```
❌ WRONG MENTAL MODEL:
   1. Start a "cluster process"
   2. Tell it to create 3 members
   3. Members join the cluster

✅ CORRECT MENTAL MODEL:
   1. Start Member 1 (it forms a 1-member cluster)
   2. Start Member 2 (it discovers Member 1, joins the cluster)
   3. Start Member 3 (it discovers Members 1 & 2, joins the cluster)
   → Now you have a 3-member cluster
```

**Think of it like a group chat:**
- You don't "create a group" first
- You start a conversation (1 person)
- Others join (2 people, 3 people, etc.)
- The "group" exists because everyone is talking to each other

**Step-by-Step: How to Form a Cluster**

**Method 1: Docker (easiest way to see it in action)**

```bash
# Terminal 1: Start first member
docker run -e HZ_CLUSTERNAME=dev hazelcast/hazelcast:5.3.6

# Output:
# Members {size:1, ver:1} [
#     Member [172.17.0.2]:5701 - this
# ]
```

At this point:
- ✅ Cluster "dev" exists (1 member)
- ✅ Member owns all 271 partitions
- ✅ Cluster is functional (can store data)

```bash
# Terminal 2: Start second member (same cluster name!)
docker run -e HZ_CLUSTERNAME=dev hazelcast/hazelcast:5.3.6

# Output on BOTH terminals:
# Members {size:2, ver:2} [
#     Member [172.17.0.2]:5701
#     Member [172.17.0.3]:5701 - this
# ]
```

**What just happened?**
1. Member 2 started
2. Member 2 broadcasted: "Anyone in cluster 'dev'?"
3. Member 1 responded: "I'm here!"
4. Member 2 joined the cluster
5. Both members exchanged partition ownership info
6. Partitions automatically rebalanced (Member 1 migrated ~135 partitions to Member 2)

```bash
# Terminal 3: Start third member
docker run -e HZ_CLUSTERNAME=dev hazelcast/hazelcast:5.3.6

# Output on ALL THREE terminals:
# Members {size:3, ver:3} [
#     Member [172.17.0.2]:5701
#     Member [172.17.0.3]:5701
#     Member [172.17.0.4]:5701 - this
# ]
```

Now you have a **3-member cluster** named "dev".

**Method 2: Java Application (Embedded Mode)**

```java
// Application 1 (e.g., server1.jar on Machine A)
public class Server1 {
    public static void main(String[] args) {
        Config config = new Config();
        config.setClusterName("production");  // ← Cluster identifier

        HazelcastInstance member = Hazelcast.newHazelcastInstance(config);
        // Member 1 starts, forms a 1-member cluster named "production"

        System.out.println("Member started: " + member.getCluster().getLocalMember());
        System.out.println("Cluster size: " + member.getCluster().getMembers().size());
    }
}
```

```java
// Application 2 (e.g., server2.jar on Machine B)
public class Server2 {
    public static void main(String[] args) {
        Config config = new Config();
        config.setClusterName("production");  // ← SAME cluster name

        HazelcastInstance member = Hazelcast.newHazelcastInstance(config);
        // Member 2 discovers Member 1, joins "production" cluster

        System.out.println("Cluster size: " + member.getCluster().getMembers().size());
        // Output: Cluster size: 2
    }
}
```

**What binds members together:**

| Factor | Details |
|---|---|
| **Cluster Name** | Must be identical (case-sensitive) |
| **Network Reachability** | Members must be able to reach each other via TCP/IP |
| **Discovery Mechanism** | Multicast, TCP/IP list, Kubernetes, AWS, etc. |
| **Hazelcast Version** | Compatible versions (5.x members can cluster together) |

**How Members Communicate with Each Other**

**1. Discovery Phase (Finding each other)**

```
Member 2 starts up:

Step 1: Broadcast discovery message
   Member 2 → Network: "Who's in cluster 'dev'?"

Step 2: Existing members respond
   Member 1 → Member 2: "I'm here! [172.17.0.2]:5701"

Step 3: Member 2 connects
   Member 2 → Member 1: TCP connection on port 5701

Step 4: Handshake & metadata exchange
   - Member 2 sends: cluster name, version, capabilities
   - Member 1 validates and accepts
   - Both exchange partition table, member list
```

**Discovery mechanisms:**

**Multicast (default for development):**
```yaml
hazelcast:
  network:
    join:
      multicast:
        enabled: true
        multicast-group: 224.2.2.3
        multicast-port: 54327
```
- Members broadcast UDP packets on LAN
- Works on same machine / same network
- NOT recommended for production (firewall issues, unreliable)

**TCP/IP (manual member list):**
```yaml
hazelcast:
  network:
    join:
      multicast:
        enabled: false
      tcp-ip:
        enabled: true
        member-list:
          - 10.0.1.10:5701
          - 10.0.1.11:5701
          - 10.0.1.12:5701
```
- Members connect to specific IP addresses
- Reliable, works across networks
- Recommended for production

**2. Ongoing Communication (After cluster formed)**

```
Member-to-Member Protocol (continuous):

1. Heartbeats (every 5 seconds)
   Member 1 → Member 2: "I'm alive"
   Member 2 → Member 1: "I'm alive"
   Member 3 → Member 1, 2: "I'm alive"

   → If no heartbeat for 60 seconds: member marked as dead

2. Partition operations
   Client → Member 1: "Put key 'order-123' = {...}"
   Member 1 checks: Partition 87 owned by Member 2
   Member 1 → Member 2: Forward operation
   Member 2: Stores data, replicates to backup (Member 3)
   Member 2 → Member 1: "Done"
   Member 1 → Client: "Success"

3. Cluster state sync
   - Partition table updates (migrations)
   - Member join/leave events
   - Lock ownership
   - CP Subsystem state (Raft protocol)

4. Data migration (when topology changes)
   Member 4 joins:
   Member 1 → Member 4: Send partitions 60-90 (data transfer)
   Member 2 → Member 4: Send partitions 150-180
   (Continuous until rebalancing complete)
```

**Communication ports:**

```
Member 1 [10.0.1.10]
├─ Port 5701: Main communication port
│  ├─ Accepts connections from other members
│  ├─ Accepts connections from clients
│  └─ Handles all data operations
│
├─ Port 5702, 5703, ... (if multiple members on same machine)
│  └─ Automatically increments if 5701 is taken
│
└─ Multicast UDP 54327 (if multicast enabled)
   └─ Discovery broadcasts
```

**3. Full Member Communication Topology**

```
3-Member Cluster (Fully Connected Mesh):

     Member 1 [10.0.1.10:5701]
         ↕ TCP ↕
    ┌────┴────┐
    ↕         ↕
Member 2      Member 3
[10.0.1.11]   [10.0.1.12]
    ↕────TCP───↕

Every member connects to every other member.
With N members: N × (N-1) ÷ 2 connections
- 3 members: 3 connections
- 10 members: 45 connections
- 100 members: 4,950 connections
```

**How Your Application Communicates with the Cluster**

**Mode 1: Client Mode (Recommended - what this project uses)**

```java
// Your Spring Boot application
ClientConfig clientConfig = new ClientConfig();
clientConfig.setClusterName("dev");
clientConfig.getNetworkConfig().addAddress("localhost:5701");  // Seed address

HazelcastInstance client = HazelcastClient.newHazelcastClient(clientConfig);
```

**What happens under the hood:**

```
Step 1: Client connects to seed address
   Client → Member 1 [localhost:5701]: "I want to join cluster 'dev'"

Step 2: Member 1 sends full cluster member list
   Member 1 → Client: "Here's the cluster:
       - Member 1: 10.0.1.10:5701
       - Member 2: 10.0.1.11:5701
       - Member 3: 10.0.1.12:5701"

Step 3: Client connects to ALL members
   Client → Member 1: TCP connection (established)
   Client → Member 2: TCP connection
   Client → Member 3: TCP connection

   ┌─────────────────────────────────────┐
   │        Your Application             │
   │        (Hazelcast Client)           │
   └──────┬──────────┬──────────┬────────┘
          │          │          │
      TCP │      TCP │      TCP │
          ↓          ↓          ↓
   ┌──────────┬──────────┬──────────┐
   │ Member 1 │ Member 2 │ Member 3 │
   └──────────┴──────────┴──────────┘

Step 4: Client operations use "smart routing"
   Client executes: map.put("order-123", data)

   Client calculates: hash("order-123") % 271 = Partition 87
   Client checks partition table: Partition 87 owned by Member 2
   Client → Member 2 DIRECTLY: Put operation
   Member 2 → Client: "Success"

   ✅ No extra hops! Client sends directly to owning member.
```

**Client benefits:**
- ✅ Smart routing (direct to owning member)
- ✅ Automatic failover (if Member 2 dies, client reconnects to others)
- ✅ No data ownership (lightweight, low memory)
- ✅ Application restart doesn't affect cluster

**Mode 2: Embedded Mode**

```java
// Member runs INSIDE your application
Config config = new Config();
config.setClusterName("dev");

HazelcastInstance member = Hazelcast.newHazelcastInstance(config);
// Your app IS a member now
```

```
Your Application = Member 1
   ├─ Business logic (REST controllers, services)
   ├─ Hazelcast member (owns partitions, stores data)
   └─ Communicates with other members directly

Pros:
✅ Zero network hops for local data
✅ Simplest setup (no separate cluster to manage)

Cons:
❌ App restart = member restart = data migration
❌ More memory usage (stores data + app code)
❌ Coupling (app and cluster lifecycle tied together)
```

**Complete Example: Full Stack Communication Flow**

```
Scenario: 3-member cluster + 1 client application

┌─────────────────────────────────────────────────────────────┐
│                    Your Spring Boot App                     │
│                   (HazelcastClient)                         │
└────┬──────────────┬──────────────┬─────────────────────────┘
     │              │              │
     │ Connected to all members    │
     │              │              │
     ↓              ↓              ↓
┌─────────┐   ┌─────────┐   ┌─────────┐
│Member 1 │←─→│Member 2 │←─→│Member 3 │
│P0-P90   │   │P91-P180 │   │P181-P270│
│Docker   │   │Docker   │   │Docker   │
└─────────┘   └─────────┘   └─────────┘
     ↕              ↕              ↕
   Fully connected mesh (members gossip)

Operation: map.put("user-42", userData)

1. Client: hash("user-42") % 271 = 137 → Partition 137
2. Client: Partition 137 owned by Member 2
3. Client → Member 2: "Put user-42 = {...}"
4. Member 2:
   - Stores in partition 137
   - Replicates to backup (Member 3 stores backup)
5. Member 2 → Client: "Success"
6. Client returns to your application

Operation: map.get("user-42")

1. Client: hash("user-42") % 271 = 137 → Partition 137
2. Client: Partition 137 owned by Member 2
3. Client → Member 2: "Get user-42"
4. Member 2: Retrieves from partition 137
5. Member 2 → Client: {userData}
6. Client returns to your application
```

**Summary: Key Takeaways**

| Question | Answer |
|---|---|
| **Is cluster a separate process?** | ❌ No - it's a logical grouping of members |
| **How to start a cluster?** | Start individual members with same cluster name |
| **Do members auto-discover?** | ✅ Yes - via multicast, TCP/IP list, or cloud APIs |
| **How do members communicate?** | TCP/IP connections, heartbeats every 5s, partition sync |
| **How does my app connect?** | Client mode: connects to all members (smart routing) |
| **What if a member dies?** | Backups promoted, clients reconnect, partitions rebalance |
| **Can I add members dynamically?** | ✅ Yes - just start new member with same cluster name |

#### Production Scenarios: Separate Machines, Networks, and Data Centers

Now let's explore how Hazelcast works in real production environments where members are not on the same machine.

**Scenario 1: Members on Separate Machines (Same Network)**

```
Office Network: 192.168.1.0/24

┌─────────────────────────────────────────────────────┐
│                  Office LAN / VPC                   │
├─────────────────────────────────────────────────────┤
│                                                     │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│  │ Server 1     │  │ Server 2     │  │ Server 3     │
│  │ 192.168.1.10 │  │ 192.168.1.11 │  │ 192.168.1.12 │
│  │ Member 1     │  │ Member 2     │  │ Member 3     │
│  │ Port: 5701   │  │ Port: 5701   │  │ Port: 5701   │
│  └──────────────┘  └──────────────┘  └──────────────┘
│         ↕                 ↕                 ↕         │
│         └─────────────────┴─────────────────┘         │
│              All can reach each other                 │
└─────────────────────────────────────────────────────┘
```

**Configuration: TCP/IP Discovery (Recommended)**

```yaml
# hazelcast.yaml (same on all members)
hazelcast:
  cluster-name: production
  network:
    port:
      auto-increment: true
      port: 5701
    join:
      multicast:
        enabled: false  # Disable multicast
      tcp-ip:
        enabled: true
        member-list:
          - 192.168.1.10  # Member 1
          - 192.168.1.11  # Member 2
          - 192.168.1.12  # Member 3
```

**How it works:**
1. Each member tries to connect to ALL IPs in the member-list
2. If Member 1 is already running, Member 2 connects to it
3. Member 2 receives the current member list from Member 1
4. All members form a mesh network

**Startup sequence:**

```bash
# Server 1 (192.168.1.10)
java -jar hazelcast.jar
# Output: Members {size:1} [Member [192.168.1.10]:5701 - this]

# Server 2 (192.168.1.11) - starts 30 seconds later
java -jar hazelcast.jar
# Tries to connect to 192.168.1.10 → SUCCESS
# Joins cluster
# Output on BOTH servers:
# Members {size:2} [
#   Member [192.168.1.10]:5701
#   Member [192.168.1.11]:5701 - this
# ]

# Server 3 (192.168.1.12) - starts 1 minute later
java -jar hazelcast.jar
# Tries to connect to 192.168.1.10 → SUCCESS (gets member list)
# Connects to all existing members
# Output on ALL THREE servers:
# Members {size:3} [
#   Member [192.168.1.10]:5701
#   Member [192.168.1.11]:5701
#   Member [192.168.1.12]:5701 - this
# ]
```

**Network requirements:**
- ✅ All servers can reach each other on port 5701 (TCP)
- ✅ Firewall rules allow incoming/outgoing on 5701
- ✅ Low latency preferred (< 10ms ideal, < 50ms acceptable)

**Scenario 2: Members Across Different Networks (VPN/VPC Peering)**

```
Company Infrastructure (Multi-Region)

┌─────────────────────────────────────────────────────┐
│           AWS VPC (us-east-1)                       │
│           10.0.0.0/16                               │
│                                                     │
│  ┌──────────────┐  ┌──────────────┐                │
│  │ EC2 Instance │  │ EC2 Instance │                │
│  │ 10.0.1.10    │  │ 10.0.1.11    │                │
│  │ Member 1     │  │ Member 2     │                │
│  └──────────────┘  └──────────────┘                │
└──────────────┬──────────────────────────────────────┘
               │
               │ VPC Peering / VPN Tunnel
               │
┌──────────────▼──────────────────────────────────────┐
│           AWS VPC (eu-west-1)                       │
│           10.1.0.0/16                               │
│                                                     │
│  ┌──────────────┐  ┌──────────────┐                │
│  │ EC2 Instance │  │ EC2 Instance │                │
│  │ 10.1.1.10    │  │ 10.1.1.11    │                │
│  │ Member 3     │  │ Member 4     │                │
│  └──────────────┘  └──────────────┘                │
└─────────────────────────────────────────────────────┘
```

**This is ONE cluster across two networks.**

**Configuration:**

```yaml
# All members use the same config
hazelcast:
  cluster-name: global-cluster
  network:
    port: 5701
    join:
      multicast:
        enabled: false
      tcp-ip:
        enabled: true
        member-list:
          - 10.0.1.10   # us-east-1 Member 1
          - 10.0.1.11   # us-east-1 Member 2
          - 10.1.1.10   # eu-west-1 Member 3
          - 10.1.1.11   # eu-west-1 Member 4

    # Optional: Specify which network interface to bind to
    interfaces:
      enabled: true
      interfaces:
        - 10.0.*.*    # For us-east-1 members
        - 10.1.*.*    # For eu-west-1 members
```

**Network requirements:**
- ✅ VPC peering or VPN tunnel between networks
- ✅ Route tables allow traffic between 10.0.0.0/16 ↔ 10.1.0.0/16
- ✅ Security groups allow TCP 5701 from both VPCs
- ⚠️ Higher latency (50-150ms typical for cross-region)

**Important consideration:**

**Single cluster across regions = Higher latency for every operation**

```
Example: User in US writes data

Client (US) → Member 1 (US): "Put key-123"
  → Member 1 calculates: Partition owned by Member 3 (EU)
  → Member 1 → Member 3 (EU): Forward operation [50ms latency]
  → Member 3 stores data
  → Member 3 → Member 4 (EU): Replicate backup [10ms latency]
  → Member 3 → Member 1 (US): "Success" [50ms latency]
  → Member 1 → Client: "Success"

Total time: ~110ms (vs 5ms same-region)
```

**When to use single cluster across networks:**
- ✅ Active-active architecture needed
- ✅ Low latency between networks (< 50ms)
- ✅ Need consistent view of data across regions
- ❌ DON'T use for high-latency networks (> 100ms)

**Scenario 3: Different Data Centers (WAN Replication)**

**This is the CORRECT approach for geographically distributed deployments.**

Instead of ONE cluster, you create **SEPARATE clusters** in each data center and use **WAN Replication** to sync between them.

```
Multi-Data Center Architecture (Recommended)

┌─────────────────────────────────────────┐
│      US East Data Center                │
│      Cluster: "us-cluster"              │
│                                         │
│  ┌────────┐  ┌────────┐  ┌────────┐    │
│  │Member 1│  │Member 2│  │Member 3│    │
│  └────────┘  └────────┘  └────────┘    │
│       ↕           ↕           ↕         │
│  All partitions replicated locally     │
└──────────────┬──────────────────────────┘
               │
               │ WAN Replication (async)
               │ Replicates changes between clusters
               │
┌──────────────▼──────────────────────────┐
│      EU West Data Center                │
│      Cluster: "eu-cluster"              │
│                                         │
│  ┌────────┐  ┌────────┐  ┌────────┐    │
│  │Member 4│  │Member 5│  │Member 6│    │
│  └────────┘  └────────┘  └────────┘    │
│       ↕           ↕           ↕         │
│  All partitions replicated locally     │
└─────────────────────────────────────────┘

               │
               │ WAN Replication (async)
               │
┌──────────────▼──────────────────────────┐
│      Asia Pacific Data Center           │
│      Cluster: "asia-cluster"            │
│                                         │
│  ┌────────┐  ┌────────┐  ┌────────┐    │
│  │Member 7│  │Member 8│  │Member 9│    │
│  └────────┘  └────────┘  └────────┘    │
└─────────────────────────────────────────┘
```

**Key difference:**
- **Single cluster**: All members know about each other, synchronous replication
- **WAN replication**: Separate clusters, asynchronous replication between clusters

**WAN Replication Configuration:**

```yaml
# US Cluster Configuration
hazelcast:
  cluster-name: us-cluster

  network:
    port: 5701
    join:
      tcp-ip:
        enabled: true
        member-list:
          - 10.0.1.10  # US Member 1
          - 10.0.1.11  # US Member 2
          - 10.0.1.12  # US Member 3

  # WAN Replication to EU cluster
  wan-replication:
    us-to-eu:
      batch-publisher:
        eu-cluster:
          cluster-name: eu-cluster
          target-endpoints:
            - 10.1.1.10:5701  # EU Member 1
            - 10.1.1.11:5701  # EU Member 2
          batch-size: 500
          batch-max-delay-millis: 1000
          response-timeout-millis: 60000

  # Apply WAN replication to specific maps
  map:
    users:
      wan-replication-ref:
        us-to-eu:
          merge-policy-class-name: com.hazelcast.spi.merge.PassThroughMergePolicy
          republishing-enabled: true
```

```yaml
# EU Cluster Configuration
hazelcast:
  cluster-name: eu-cluster

  network:
    port: 5701
    join:
      tcp-ip:
        enabled: true
        member-list:
          - 10.1.1.10  # EU Member 1
          - 10.1.1.11  # EU Member 2
          - 10.1.1.12  # EU Member 3

  # WAN Replication to US cluster (bidirectional)
  wan-replication:
    eu-to-us:
      batch-publisher:
        us-cluster:
          cluster-name: us-cluster
          target-endpoints:
            - 10.0.1.10:5701  # US Member 1
            - 10.0.1.11:5701  # US Member 2
```

**How WAN Replication works:**

```
User writes to US cluster:

1. Client (US) → US Member 1: map.put("user-123", data)
2. US Member 1: Stores in partition, replicates to US backup (FAST, local)
3. US Member 1 → Client: "Success" (5ms response time)
4. Background: US Member 1 → EU Cluster: Replicate change (async, batched)
5. EU Cluster receives update ~1-5 seconds later
6. EU Cluster stores "user-123" data

User reads from EU cluster:
- Gets local copy (fast, no cross-region call)
- May be slightly stale (eventual consistency)
```

**Benefits of WAN Replication:**

| Aspect | Single Cluster | WAN Replication |
|---|---|---|
| **Read latency** | High (may cross regions) | Low (always local) |
| **Write latency** | High (synchronous cross-region) | Low (async replication) |
| **Consistency** | Strong (immediate) | Eventual (1-5s delay) |
| **Datacenter failure** | Cluster may lose quorum | Other clusters keep running |
| **Network partition** | Split-brain risk | Each cluster independent |
| **Use case** | Same region, low latency | Global distribution |

**Firewall & Network Configuration Checklist**

**For single cluster (same network or VPN):**

```bash
# Each member needs these ports open:
5701/tcp  # Main Hazelcast port (or 5701-5710 if auto-increment enabled)

# Firewall rules (example using iptables)
# Allow incoming from other members
iptables -A INPUT -p tcp --dport 5701 -s 10.0.1.0/24 -j ACCEPT
iptables -A INPUT -p tcp --dport 5701 -s 10.1.1.0/24 -j ACCEPT

# AWS Security Group (example)
# Inbound rules:
# Type: Custom TCP
# Port: 5701
# Source: sg-12345678 (security group of other members)
```

**For WAN replication:**

```bash
# Each cluster needs:
5701/tcp  # Internal cluster communication (within cluster)
5701/tcp  # WAN replication endpoint (exposed to other clusters)

# Example: US cluster needs to allow EU cluster IPs
iptables -A INPUT -p tcp --dport 5701 -s 10.1.1.0/24 -j ACCEPT

# EU cluster needs to allow US cluster IPs
iptables -A INPUT -p tcp --dport 5701 -s 10.0.1.0/24 -j ACCEPT
```

**Real-World Architecture Examples**

**Example 1: E-commerce (3 AWS regions)**

```
Strategy: WAN Replication (3 separate clusters)

US-EAST-1 Cluster (primary for US customers)
  ├─ 5 EC2 instances (m5.2xlarge)
  ├─ Handles US traffic (low latency)
  └─ Replicates to EU and APAC

EU-WEST-1 Cluster (primary for EU customers)
  ├─ 5 EC2 instances (m5.2xlarge)
  ├─ Handles EU traffic (low latency)
  └─ Replicates to US and APAC

AP-SOUTHEAST-1 Cluster (primary for Asia customers)
  ├─ 5 EC2 instances (m5.2xlarge)
  ├─ Handles Asia traffic (low latency)
  └─ Replicates to US and EU

Each cluster:
- Fully independent (survives datacenter outage)
- Local read/write (fast)
- Eventual consistency across regions (acceptable for product catalog)
```

**Example 2: Financial Services (Active-Active in same region)**

```
Strategy: Single Cluster (2 availability zones in same region)

AWS us-east-1a
  ├─ 3 EC2 instances
  └─ 10.0.1.0/24

AWS us-east-1b (different AZ, same region)
  ├─ 3 EC2 instances
  └─ 10.0.2.0/24

VPC allows communication between subnets (< 5ms latency)

Configuration:
hazelcast:
  cluster-name: trading-cluster
  network:
    join:
      tcp-ip:
        enabled: true
        member-list:
          - 10.0.1.10
          - 10.0.1.11
          - 10.0.1.12
          - 10.0.2.10
          - 10.0.2.11
          - 10.0.2.12

Benefit:
- Single cluster (strong consistency)
- Survives AZ failure
- Low latency (same region)
```

**Decision Matrix: When to Use What?**

| Scenario | Solution | Why |
|---|---|---|
| **Same office/datacenter** | Single cluster, multicast or TCP/IP | Simple, low latency |
| **Multiple availability zones (same region)** | Single cluster, TCP/IP | Low latency (< 10ms), strong consistency |
| **Multiple regions (< 50ms latency)** | Single cluster, TCP/IP | Acceptable latency, strong consistency needed |
| **Multiple regions (> 50ms latency)** | WAN replication | High latency → use separate clusters |
| **Global deployment (US, EU, Asia)** | WAN replication | Each region independent, eventual consistency OK |
| **Cross-cloud (AWS + Azure)** | WAN replication | Different networks, use WAN over public internet/VPN |
| **Development (same machine)** | Single cluster, multicast | Simplest setup |

**Troubleshooting Network Issues**

```bash
# Test if members can reach each other
# From Member 1, test connection to Member 2:
telnet 10.0.1.11 5701
# Should connect successfully

# Check if port is listening
netstat -an | grep 5701
# Should show LISTEN on 5701

# Check Hazelcast logs for connection issues
# Look for:
# - "Connection refused" → Firewall blocking or member not running
# - "Timeout" → Network latency too high
# - "Different cluster name" → Configuration mismatch
```

### Client

A **client** is a lightweight process that:
- Connects to the cluster **from the outside** – it does not own any data.
- Issues commands (put, get, query) which are routed to the correct member.
- Does not need to be in the same JVM or even on the same machine.
- Ideal for application servers, microservices, and CLI tools.

```
  ┌──────────────────────────────────────────┐
  │               Hazelcast Cluster          │
  │   ┌────────┐  ┌────────┐  ┌────────┐    │
  │   │Member 1│  │Member 2│  │Member 3│    │
  │   └────────┘  └────────┘  └────────┘    │
  └──────────────────────────────────────────┘
          ▲               ▲
          │               │
   ┌──────┴──────┐  ┌──────┴──────┐
   │  App A      │  │  App B      │
   │ (Client)    │  │ (Client)    │
   └─────────────┘  └─────────────┘
```

### Partition

Hazelcast splits the key space into **271 partitions** by default. Each partition is owned by exactly one member, with one or more backup copies on other members.

When you call `map.put("order-42", order)`:
1. Hazelcast hashes the key `"order-42"`.
2. The hash determines which partition (0–270) owns that key.
3. The partition table tells the client which member owns that partition.
4. The put is sent directly to that member.

This is why Hazelcast scales horizontally: adding a member redistributes partitions so every member holds roughly the same amount of data.

#### The Member-Partition Relationship Explained

Think of partitions like **storage boxes** and members like **warehouses**.

**Key concepts:**
- **271 partitions** (numbered 0-270) – these are fixed logical containers for your data
- **N members** (you decide) – these are the physical machines/JVMs that own the partitions
- **Each partition is owned by exactly one member** at any given time
- **Each member owns roughly 271/N partitions**

**Example with 3 members:**

```
┌─────────────────────────────────────────────────────────────┐
│                     Hazelcast Cluster                       │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Member 1                Member 2                Member 3  │
│  ┌──────────┐            ┌──────────┐            ┌──────────┐
│  │ Primary: │            │ Primary: │            │ Primary: │
│  │ P0-P90   │            │ P91-P180 │            │ P181-P270│
│  │          │            │          │            │          │
│  │ Backup:  │            │ Backup:  │            │ Backup:  │
│  │ P181-P270│            │ P0-P90   │            │ P91-P180 │
│  └──────────┘            └──────────┘            └──────────┘
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

**What happens when you write data?**

```java
map.put("user-123", userData);
```

1. **Hash the key:** `hash("user-123") % 271 = 87` → partition 87
2. **Look up owner:** Partition 87 is owned by Member 1
3. **Send to Member 1:** The data is written to Member 1's memory
4. **Replicate to backup:** Member 2 stores a backup copy (in case Member 1 crashes)

**What happens when a member joins?**

Imagine you start with 2 members, then add a 3rd:

```
BEFORE (2 members):
Member 1: owns P0-P135    (136 partitions)
Member 2: owns P136-P270  (135 partitions)

AFTER (3 members):
Member 1: owns P0-P90     (91 partitions)   ← gave away ~45 partitions
Member 2: owns P91-P180   (90 partitions)   ← gave away ~45 partitions
Member 3: owns P181-P270  (90 partitions)   ← received ~90 partitions
```

Hazelcast automatically **migrates** partitions from the existing members to the new one. During migration:
- Data is copied to the new member
- Clients are transparently redirected to the new owner
- No downtime (migrations happen in the background)

**What happens when a member leaves (gracefully)?**

```
BEFORE (3 members):
Member 1: owns P0-P90
Member 2: owns P91-P180
Member 3: owns P181-P270   ← shutting down

AFTER (2 members):
Member 1: owns P0-P135     ← received ~45 partitions from Member 3
Member 2: owns P136-P270   ← received ~45 partitions from Member 3
```

Member 3's partitions are redistributed to the remaining members.

**What happens when a member crashes (ungracefully)?**

```
Member 1: owns P0-P90     + backups of P181-P270
Member 2: owns P91-P180   + backups of P0-P90
Member 3: CRASHED (owned P181-P270)

Hazelcast immediately promotes backups:
Member 1: P181-P270 backups → PRIMARY ✓
Member 2: Creates new backups of P181-P270
```

The backup copies **instantly become primary**, so no data is lost. New backups are then created on the remaining members.

**Why 271 partitions?**

- 271 is a prime number, which gives better hash distribution (fewer collisions)
- It's large enough to balance across many members
- Small enough to keep overhead manageable
- Configurable via `hazelcast.partition.count` system property (must be set before cluster starts)

**Key takeaway:** Members are **dynamic** (you can add/remove them), but partitions are **fixed** (always 271). The cluster automatically rebalances partition ownership to keep load evenly distributed.

#### What Exactly IS a Partition?

A **partition is NOT a physical piece of memory**. It's a **logical container** – just a number (0-270) that groups keys together.

Think of it like this:
```
Your data:
┌─────────────────────────────────────────────────────────────┐
│ "user-123" → {name: "Alice"}                                │
│ "order-456" → {total: 99.99}                                │
│ "session-789" → {token: "abc"}                              │
└─────────────────────────────────────────────────────────────┘
                        ↓
              Hazelcast hashes each key
                        ↓
┌─────────────────────────────────────────────────────────────┐
│ "user-123"    → hash % 271 = Partition 42                   │
│ "order-456"   → hash % 271 = Partition 157                  │
│ "session-789" → hash % 271 = Partition 89                   │
└─────────────────────────────────────────────────────────────┘
                        ↓
              Stored in Member's RAM
                        ↓
┌─────────────────────────────────────────────────────────────┐
│ Member 1's RAM (JVM Heap):                                  │
│   Partition 42:  ["user-123" → {name: "Alice"}]            │
│   Partition 89:  ["session-789" → {token: "abc"}]          │
│                                                             │
│ Member 2's RAM (JVM Heap):                                  │
│   Partition 157: ["order-456" → {total: 99.99}]            │
└─────────────────────────────────────────────────────────────┘
```

**So a partition is:**
- ✓ A logical grouping mechanism (just a number)
- ✓ Stored entirely in RAM (JVM heap memory)
- ✗ NOT a pre-allocated block of memory
- ✗ NOT stored on disk (by default)

#### Common Misconception: "Can I Only Store 271 Keys?"

**NO!** This is a critical misunderstanding. Let me clarify:

**Each partition can hold UNLIMITED keys** (limited only by available memory).

Think of partitions like **folders** on your computer:
```
Partition 0/     ← Can hold 1 file or 1,000,000 files!
  ├── user-123
  ├── user-456
  ├── user-789
  ├── session-abc
  ├── session-def
  └── ... (unlimited)

Partition 1/
  ├── order-555
  ├── order-999
  └── ... (unlimited)

Partition 2/
  └── ... (unlimited)
```

**Why multiple keys map to the same partition:**

When Hazelcast hashes a key, it uses **modulo 271**:

```java
// Hash calculation (simplified)
int partitionId = hash(key) % 271;

// Examples:
hash("user-1")    = 458392   → 458392 % 271 = 42  → Partition 42
hash("user-2")    = 982341   → 982341 % 271 = 42  → Partition 42 (same!)
hash("user-3")    = 123456   → 123456 % 271 = 157 → Partition 157
hash("order-100") = 777888   → 777888 % 271 = 42  → Partition 42 (same!)
```

**Notice:** "user-1", "user-2", and "order-100" all hash to **Partition 42**.

**Real-world example:**

```
You have: 1,000,000 keys in your cache

271 partitions means:
→ Average of ~3,690 keys per partition (1,000,000 ÷ 271)
→ Some partitions may have 3,500 keys
→ Some may have 4,000 keys
→ Hash function distributes evenly

With 3 members:
→ Member 1: owns ~90 partitions → stores ~332,000 keys
→ Member 2: owns ~90 partitions → stores ~332,000 keys
→ Member 3: owns ~91 partitions → stores ~336,000 keys
```

**How many keys can you store?**

| Scenario | Number of Keys | Explanation |
|---|---|---|
| 1 member, 271 partitions | **Unlimited** (limited by JVM heap) | All 271 partitions on 1 member |
| 3 members, 271 partitions | **Unlimited** (limited by total heap) | Partitions distributed across members |
| 10 members, 271 partitions | **Unlimited** (limited by total heap) | Each member owns ~27 partitions |

**The only limits are:**
1. **JVM heap memory** per member (e.g., `-Xmx16g` = max 16GB heap)
2. **Eviction policies** (if you configured a max entry count)
3. **Network bandwidth** (for replication/migration)

**Visual proof with actual numbers:**

```
Scenario: Store 1 million user records

┌─────────────────────────────────────────────────────────┐
│                  1,000,000 keys total                   │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  Partition 0:   3,698 keys                             │
│  Partition 1:   3,721 keys                             │
│  Partition 2:   3,655 keys                             │
│  ...                                                   │
│  Partition 270: 3,702 keys                             │
│                                                         │
│  Total: 271 partitions × ~3,690 keys each             │
└─────────────────────────────────────────────────────────┘

With 3 members, partition distribution:

Member 1 (owns P0-P90):
  → 91 partitions × 3,690 keys/partition
  → ~335,000 keys stored

Member 2 (owns P91-P180):
  → 90 partitions × 3,690 keys/partition
  → ~332,000 keys stored

Member 3 (owns P181-P270):
  → 90 partitions × 3,690 keys/partition
  → ~332,000 keys stored
```

**Adding more members does NOT increase key capacity**
**It DOES:**
- ✅ Distribute load across more machines
- ✅ Reduce memory per member
- ✅ Improve fault tolerance
- ✅ Increase throughput (more CPUs handling requests)

**Example:**

```
1 million keys, 1GB total data

1 member:
  └─ Stores 1,000,000 keys = 1GB RAM (all data on 1 machine)

3 members:
  ├─ Member 1: ~333,000 keys = ~333MB RAM
  ├─ Member 2: ~333,000 keys = ~333MB RAM
  └─ Member 3: ~334,000 keys = ~334MB RAM

10 members:
  ├─ Member 1: ~100,000 keys = ~100MB RAM
  ├─ Member 2: ~100,000 keys = ~100MB RAM
  └─ ... (each member stores ~1/10th of the data)
```

**Summary:**

| Statement | True/False |
|---|---|
| "Each partition can only hold 1 key" | ❌ FALSE - Unlimited keys per partition |
| "I can only store 271 keys total" | ❌ FALSE - You can store millions/billions |
| "More members = more storage capacity" | ❌ FALSE - Same total capacity, distributed |
| "More members = less RAM per member" | ✅ TRUE - Same data spread across more machines |
| "More members = better performance" | ✅ TRUE - More CPUs, better throughput |
| "271 is the number of buckets, not capacity" | ✅ TRUE - Partitions are just buckets |

#### How Much Memory Does a Member Use?

**Memory = JVM Heap Size** (configurable when you start the JVM)

Each Hazelcast member is a Java process, so memory is controlled by standard JVM arguments:

```bash
# Small member (2GB heap)
java -Xms2g -Xmx2g -jar hazelcast.jar

# Large member (16GB heap)
java -Xms16g -Xmx16g -jar hazelcast.jar

# Docker example (what this project uses)
docker run -e JAVA_OPTS="-Xms512m -Xmx512m" hazelcast/hazelcast:5.3.6
```

**Important JVM flags:**
- `-Xms` = initial heap size (start with this much RAM)
- `-Xmx` = maximum heap size (never grow beyond this)
- **Best practice:** Set `-Xms` = `-Xmx` to avoid dynamic resizing overhead

**How much RAM does your data actually use?**

Hazelcast stores everything in the JVM heap. The memory usage depends on:
- Number of entries in your maps
- Size of each entry (serialized object size)
- Number of backups (default = 1, meaning 2x storage: 1 primary + 1 backup)

**Example calculation:**
```
1 million entries
× 1 KB per entry (average)
× 2 (1 primary + 1 backup)
─────────────────────────
= 2 GB of data

With 3 members:
Each member stores ~667 MB (2 GB ÷ 3)
Plus JVM overhead (~20%)
Recommended heap: 1 GB per member
```

#### Can You Limit How Much Data a Member Stores?

**Yes!** Use **eviction policies** to cap the number of entries per member:

```java
MapConfig mapConfig = new MapConfig("items");

// Option 1: Limit total entries per member
mapConfig.getEvictionConfig()
    .setMaxSizePolicy(MaxSizePolicy.PER_NODE)
    .setSize(10_000)                        // Max 10K entries per member
    .setEvictionPolicy(EvictionPolicy.LRU); // Evict least-recently-used

// Option 2: Limit by heap percentage
mapConfig.getEvictionConfig()
    .setMaxSizePolicy(MaxSizePolicy.USED_HEAP_PERCENTAGE)
    .setSize(60)                            // Use max 60% of heap
    .setEvictionPolicy(EvictionPolicy.LRU);
```

**Available eviction policies:**
- `PER_NODE` – Max entries per member
- `USED_HEAP_PERCENTAGE` – Max % of JVM heap
- `USED_HEAP_SIZE` – Max heap in MB
- `FREE_HEAP_PERCENTAGE` – Keep at least X% heap free

When the limit is reached, Hazelcast automatically evicts entries using LRU (Least Recently Used), LFU (Least Frequently Used), or RANDOM.

#### Where Is Data Stored? (RAM vs Disk)

**By default: 100% RAM, 0% Disk**

Hazelcast is an **in-memory** data grid. Everything lives in the JVM heap:

```
┌─────────────────────────────────────────────┐
│          Operating System (Linux/Mac)       │
├─────────────────────────────────────────────┤
│                                             │
│   ┌─────────────────────────────────────┐   │
│   │  JVM Process (Hazelcast Member)     │   │
│   ├─────────────────────────────────────┤   │
│   │  Heap Memory (RAM)                  │   │
│   │  ┌───────────────────────────────┐  │   │
│   │  │ Partition 0: [data...]        │  │   │
│   │  │ Partition 1: [data...]        │  │   │
│   │  │ Partition 2: [data...]        │  │   │
│   │  │ ...                           │  │   │
│   │  └───────────────────────────────┘  │   │
│   └─────────────────────────────────────┘   │
│                                             │
│   Disk: /var/lib/hazelcast (empty)          │
│                                             │
└─────────────────────────────────────────────┘
```

**What happens on restart/crash?**

| Scenario | Default Behavior | With Persistence Enabled |
|---|---|---|
| Member restarts (graceful) | ❌ Data lost | ✅ Data reloaded from disk |
| Member crashes | ❌ Data lost (recovered from backups on other members) | ✅ Data reloaded from disk on restart |
| Entire cluster shuts down | ❌ ALL data lost forever | ✅ Data reloaded when cluster restarts |
| VM/server reboots | ❌ ALL data lost forever | ✅ Data reloaded when cluster restarts |

**Persistence options to prevent data loss:**

**Option 1: Hot Restart / Persistence (Enterprise feature)**
```yaml
# hazelcast.yaml
hazelcast:
  persistence:
    enabled: true
    base-dir: /var/lib/hazelcast/persistence
    backup-dir: /var/lib/hazelcast/backup
```
Periodically writes snapshots to disk. On restart, members reload from disk.

**Option 2: MapStore (sync to external database)**
```java
public class OrderMapStore implements MapStore<String, Order> {
    @Override
    public void store(String key, Order order) {
        // Write to PostgreSQL/MySQL/etc
        database.save(key, order);
    }

    @Override
    public Order load(String key) {
        // Load from database on cache miss
        return database.findById(key);
    }
}
```
Every `map.put()` also writes to your database. On restart, Hazelcast loads data from the database.

**Option 3: Keep backups on multiple members (default)**
```yaml
hazelcast:
  map:
    default:
      backup-count: 1  # 1 backup copy on another member
```
If 1 member crashes, data is NOT lost because backups exist on other members. BUT if the ENTIRE cluster shuts down, data is lost.

#### How to Install / Deploy Hazelcast Members?

**Method 1: Docker (what this project uses)**

```yaml
# docker-compose.yml
services:
  hazelcast:
    image: hazelcast/hazelcast:5.3.6
    environment:
      HZ_CLUSTERNAME: dev
      JAVA_OPTS: "-Xms512m -Xmx512m"
    ports:
      - "5701:5701"
```

```bash
docker-compose up -d          # Start member
docker-compose scale hazelcast=3  # Run 3 members
```

**Method 2: Download and run JAR directly**

```bash
# Download
wget https://github.com/hazelcast/hazelcast/releases/download/v5.3.6/hazelcast-5.3.6.tar.gz
tar -xzf hazelcast-5.3.6.tar.gz
cd hazelcast-5.3.6

# Start member
bin/hz start
```

**Method 3: Embedded in your Java application**

```java
// Add to pom.xml or build.gradle
// implementation 'com.hazelcast:hazelcast:5.3.6'

Config config = new Config();
config.setClusterName("dev");
config.getNetworkConfig().setPort(5701);

HazelcastInstance hz = Hazelcast.newHazelcastInstance(config);
// Member starts immediately when this line runs
```

**Method 4: Kubernetes (production)**

```bash
# Using Hazelcast Helm chart
helm repo add hazelcast https://hazelcast-charts.s3.amazonaws.com/
helm install my-cluster hazelcast/hazelcast \
  --set cluster.memberCount=3 \
  --set mancenter.enabled=true
```

**Method 5: Systemd service (Linux VM)**

```bash
# /etc/systemd/system/hazelcast.service
[Unit]
Description=Hazelcast Member
After=network.target

[Service]
Type=simple
User=hazelcast
ExecStart=/opt/hazelcast/bin/hz start
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable hazelcast
sudo systemctl start hazelcast
```

**How members find each other (cluster formation):**

**Auto-discovery methods:**

1. **Multicast** (default for local dev)
   - Members broadcast on local network
   - All members with same cluster name join together
   - Works on same machine / same LAN

2. **TCP/IP** (manual list)
   ```yaml
   hazelcast:
     network:
       join:
         multicast:
           enabled: false
         tcp-ip:
           enabled: true
           member-list:
             - 192.168.1.10
             - 192.168.1.11
             - 192.168.1.12
   ```

3. **Kubernetes** (uses K8s API)
   ```yaml
   hazelcast:
     network:
       join:
         kubernetes:
           enabled: true
           namespace: default
           service-name: hazelcast
   ```

4. **AWS / Azure / GCP** (cloud provider APIs)
   - Members discover each other via cloud provider tags

**This project's setup (Docker):**
- Uses default multicast discovery
- All containers with `HZ_CLUSTERNAME=dev` automatically form a cluster
- No manual configuration needed!

#### What Is Cache Reload and When Should You Do It?

**Cache reload** (also called **cache warming** or **cache preloading**) is the process of populating your Hazelcast cache with data BEFORE your application starts handling requests.

**The problem it solves: Cold Start**

```
Scenario: Your app just started, cache is empty

User request #1: GET /product/123
   ↓
   Cache: MISS ❌ (not in Hazelcast)
   ↓
   Database: SELECT * FROM products WHERE id = 123 (SLOW! 50ms)
   ↓
   Cache: Store result
   ↓
   Response: 50ms ⚠️

User request #2: GET /product/123
   ↓
   Cache: HIT ✅ (found in Hazelcast)
   ↓
   Response: 2ms ⚡
```

**Without cache reload:** First users experience SLOW responses while the cache fills up.
**With cache reload:** Cache is already populated, ALL users get fast responses from the start.

**When Should You Reload the Cache?**

| Scenario | Should Reload? | Why |
|---|---|---|
| **Application startup** | ✅ Yes | Avoid cold start, ensure fast responses immediately |
| **Full cluster restart** | ✅ Yes | All data lost (unless persistence enabled) |
| **Member crash (with backups)** | ❌ No | Data automatically recovered from backups |
| **After database migration** | ✅ Yes | Cache contains old/stale data |
| **Scheduled cache refresh** | ✅ Yes | Keep cache in sync with database (e.g., nightly reload) |
| **Specific entries changed in DB** | ⚠️ Partial | Only reload the changed entries |
| **New member joins cluster** | ❌ No | Partitions automatically migrate with data |
| **Cache eviction occurred** | ❌ No | Evicted data reloads on-demand (lazy loading) |

**How to Implement Cache Reload in Hazelcast**

**Strategy 1: MapLoader (Lazy Loading – Recommended)**

Hazelcast automatically loads data from your database **on cache miss**:

```java
public class ProductMapLoader implements MapLoader<String, Product> {

    @Autowired
    private ProductRepository repository;

    @Override
    public Product load(String key) {
        // Called when key is NOT in cache
        return repository.findById(key).orElse(null);
    }

    @Override
    public Map<String, Product> loadAll(Collection<String> keys) {
        // Batch load multiple keys at once (more efficient)
        List<Product> products = repository.findAllById(keys);
        return products.stream()
            .collect(Collectors.toMap(Product::getId, p -> p));
    }

    @Override
    public Iterable<String> loadAllKeys() {
        // Optional: Called on startup to preload ALL keys
        // Return empty list to disable preloading
        return repository.findAllIds();
    }
}
```

**Configure it:**

```java
@Configuration
public class HazelcastConfig {

    @Bean
    public Config hazelcastConfig(ProductMapLoader productMapLoader) {
        Config config = new Config();

        MapConfig mapConfig = new MapConfig("products");

        MapStoreConfig storeConfig = new MapStoreConfig()
            .setImplementation(productMapLoader)
            .setInitialLoadMode(InitialLoadMode.EAGER);  // Load on startup

        mapConfig.setMapStoreConfig(storeConfig);
        config.addMapConfig(mapConfig);

        return config;
    }
}
```

**Initial load modes:**

```java
// Option 1: EAGER – Load all data on cluster startup (cache warming)
.setInitialLoadMode(InitialLoadMode.EAGER)

// Option 2: LAZY – Load data only when accessed (default)
.setInitialLoadMode(InitialLoadMode.LAZY)
```

**Strategy 2: Manual Reload (Full Control)**

Load data programmatically when you decide:

```java
@Service
public class CacheWarmupService {

    @Autowired
    private HazelcastInstance hazelcast;

    @Autowired
    private ProductRepository repository;

    @PostConstruct  // Run on application startup
    public void warmupCache() {
        IMap<String, Product> cache = hazelcast.getMap("products");

        if (cache.isEmpty()) {
            System.out.println("Cache is cold, warming up...");

            List<Product> allProducts = repository.findAll();

            // Load all products into cache
            allProducts.forEach(product ->
                cache.put(product.getId(), product)
            );

            System.out.println("Cache warmed with " + allProducts.size() + " products");
        }
    }
}
```

**Strategy 3: Selective Reload (Hot Data Only)**

Only preload frequently accessed data:

```java
public void warmupHotData() {
    IMap<String, Product> cache = hazelcast.getMap("products");

    // Only load best-selling products
    List<Product> hotProducts = repository.findTop1000ByOrderBySalesDesc();

    hotProducts.forEach(product ->
        cache.put(product.getId(), product)
    );

    // Other products load lazily on first access
}
```

**Strategy 4: Scheduled Refresh**

Reload cache periodically to stay in sync with database:

```java
@Component
public class CacheRefreshScheduler {

    @Autowired
    private HazelcastInstance hazelcast;

    @Autowired
    private ProductRepository repository;

    @Scheduled(cron = "0 0 2 * * ?")  // Every day at 2 AM
    public void refreshCache() {
        IMap<String, Product> cache = hazelcast.getMap("products");

        // Option 1: Clear and reload all
        cache.clear();
        List<Product> allProducts = repository.findAll();
        allProducts.forEach(p -> cache.put(p.getId(), p));

        // Option 2: Update only changed entries
        List<Product> updatedProducts = repository.findUpdatedSince(lastRefreshTime);
        updatedProducts.forEach(p -> cache.put(p.getId(), p));
    }
}
```

**Best Practices for Cache Reload**

| Practice | Why |
|---|---|
| **Preload hot data only** | Faster startup, less memory usage |
| **Use MapLoader with LAZY mode** | Data loads automatically on-demand |
| **Batch load operations** | Use `putAll()` instead of multiple `put()` calls |
| **Reload during low-traffic periods** | Avoid performance impact during peak hours |
| **Monitor reload progress** | Log progress for large datasets |
| **Set appropriate TTL** | Auto-expire stale data instead of manual refresh |
| **Use persistence for critical data** | Avoid need for reload on restart |

**Real-World Example: E-Commerce Product Catalog**

```java
@Service
public class ProductCacheService {

    @Autowired
    private HazelcastInstance hazelcast;

    @Autowired
    private ProductRepository repository;

    @PostConstruct
    public void initialize() {
        IMap<String, Product> productCache = hazelcast.getMap("products");

        if (productCache.isEmpty()) {
            // Warm up with featured/bestseller products only
            warmupHotProducts(productCache);
        }
    }

    private void warmupHotProducts(IMap<String, Product> cache) {
        // Load only 10K most popular products
        List<Product> topProducts = repository
            .findTop10000ByOrderByViewCountDesc();

        // Batch insert for efficiency
        Map<String, Product> batch = topProducts.stream()
            .collect(Collectors.toMap(Product::getId, p -> p));

        cache.putAll(batch);  // Single operation, much faster

        log.info("Cache warmed with {} hot products", batch.size());
    }

    public Product getProduct(String id) {
        IMap<String, Product> cache = hazelcast.getMap("products");

        // If not in cache (less popular product), load from DB
        return cache.computeIfAbsent(id, key -> {
            log.debug("Cache miss for product {}, loading from DB", key);
            return repository.findById(key).orElse(null);
        });
    }

    @Scheduled(fixedDelay = 3600000)  // Every hour
    public void refreshChangedProducts() {
        IMap<String, Product> cache = hazelcast.getMap("products");

        // Only update products modified in last hour
        LocalDateTime oneHourAgo = LocalDateTime.now().minusHours(1);
        List<Product> updatedProducts = repository
            .findByUpdatedAtAfter(oneHourAgo);

        updatedProducts.forEach(product -> {
            cache.set(product.getId(), product);  // Update cache
            log.debug("Refreshed product {} in cache", product.getId());
        });
    }
}
```

**When NOT to Reload**

❌ **Don't reload if:**
- You have persistence enabled (data survives restart)
- Only one member restarted (backups auto-restore data)
- Cache is small and lazy loading is fast enough
- Data changes frequently (cache will be stale immediately)
- You're using write-through MapStore (cache always in sync with DB)

**Summary: Quick Decision Guide**

```
Do you need cache reload?

├─ Entire cluster restarted?
│  └─ YES → Full reload required
│
├─ Application just deployed?
│  └─ YES → Warm up hot data
│
├─ Database has new data?
│  └─ YES → Partial reload or scheduled refresh
│
├─ Using MapLoader with EAGER mode?
│  └─ YES → Automatic reload on startup
│
├─ Using persistence?
│  └─ YES → No reload needed
│
└─ Single member crashed?
   └─ NO reload needed (backups restore automatically)
```

### Near Cache

A **Near Cache** is an optional local cache inside the client JVM. When a client reads a key, the value is stored locally. Subsequent reads for the same key skip the network entirely.

- Drastically reduces read latency for hot keys.
- Trade-off: data can be slightly stale (eventually consistent).
- Invalidated automatically when the owning member updates the entry.

---

## 3. Deployment Modes

### Embedded (Member) Mode

The Hazelcast member starts **inside** your application JVM.

```java
Config config = new Config();
config.setClusterName("dev");
HazelcastInstance hz = Hazelcast.newHazelcastInstance(config);
```

- Pro: No separate process to manage, lowest latency.
- Con: Application restarts take the member down, causing data migration.
- Best for: Microservices that are always-on and scale as a cluster.

### Client / Server Mode

Members run as **standalone processes** (e.g. in Docker). Applications connect as clients.

```java
ClientConfig clientConfig = new ClientConfig();
clientConfig.setClusterName("dev");
clientConfig.getNetworkConfig().addAddress("localhost:5701");
HazelcastInstance hz = HazelcastClient.newHazelcastClient(clientConfig);
```

- Pro: Application restarts have zero impact on cluster data.
- Con: One extra network hop per operation.
- Best for: Production deployments, Dockerized environments (like this project).

---

## 4. Distributed Data Structures

### IMap – Distributed Map

The most commonly used structure. Behaves like `java.util.concurrent.ConcurrentHashMap` but distributed across all members.

```java
IMap<String, Order> orders = hz.getMap("orders");

// Basic operations
orders.put("ord-1", new Order(...));          // write
Order o = orders.get("ord-1");                // read
orders.remove("ord-1");                       // delete
boolean exists = orders.containsKey("ord-1"); // check

// Conditional operations (atomic)
orders.putIfAbsent("ord-1", newOrder);
orders.replace("ord-1", oldOrder, updatedOrder);

// Bulk
Set<Map.Entry<String, Order>> all = orders.entrySet();

// Async (non-blocking)
CompletionStage<Order> future = orders.getAsync("ord-1");
```

### IQueue – Distributed Queue

FIFO queue shared across all clients/members. Backed by Hazelcast storage so it survives member restarts when persistence is enabled.

```java
IQueue<String> tasks = hz.getQueue("task-queue");

tasks.offer("task-1");           // add (returns false if full)
tasks.put("task-2");             // add (blocks if full)
String next = tasks.poll();      // remove head (null if empty)
String peek = tasks.peek();      // read head without removing
```

Typical use: producer/consumer work queues between microservices.

### ISet and IList

`ISet` – distributed set (no duplicates):

```java
ISet<String> tags = hz.getSet("tags");
tags.add("java");
tags.add("java");   // duplicate – ignored
tags.size();        // 1
```

`IList` – ordered distributed list:

```java
IList<String> items = hz.getList("items");
items.add("first");
items.add("second");
items.get(0);       // "first"
```

### ITopic – Pub/Sub Messaging

Publish messages to all subscribers across the cluster without a message broker.

```java
// Publisher
ITopic<String> topic = hz.getTopic("alerts");
topic.publish("Server CPU > 90%");

// Subscriber (on any member or client)
topic.addMessageListener(message -> {
    System.out.println("Received: " + message.getMessageObject());
});
```

### ReplicatedMap

Like `IMap`, but every member holds a **full copy** of the map (no partitioning). Reads are always local (zero network hops). Best for small, read-heavy configuration or lookup data.

```java
ReplicatedMap<String, Config> cfg = hz.getReplicatedMap("app-config");
cfg.put("timeout", new Config(30));
Config local = cfg.get("timeout");  // reads from local memory
```

---

## 5. The Hazelcast API

### Obtaining a HazelcastInstance

Everything starts with a `HazelcastInstance`. There is one per JVM (member or client).

```java
// Member mode
HazelcastInstance member = Hazelcast.newHazelcastInstance(new Config());

// Client mode
HazelcastInstance client = HazelcastClient.newHazelcastClient(new ClientConfig());
```

### Getting a distributed structure

All structures are identified by **name**. The same name on any member or client refers to the same logical structure.

```java
IMap<K, V>       map   = hz.getMap("my-map");
IQueue<T>        queue = hz.getQueue("my-queue");
ISet<T>          set   = hz.getSet("my-set");
IList<T>         list  = hz.getList("my-list");
ITopic<T>        topic = hz.getTopic("my-topic");
IAtomicLong      ctr   = hz.getCPSubsystem().getAtomicLong("counter");
FencedLock       lock  = hz.getCPSubsystem().getLock("my-lock");
```

### Cluster information

```java
Cluster cluster = hz.getCluster();
Set<Member> members = cluster.getMembers();
members.forEach(m -> System.out.println(m.getAddress()));

// Local member (only on server-mode HazelcastInstance)
Member localMember = cluster.getLocalMember();
```

### Lifecycle

```java
hz.getLifecycleService().isRunning();  // true/false
hz.shutdown();                          // graceful shutdown
```

---

## 6. Entry Lifecycle – TTL and Eviction

### Time-to-Live (TTL)

An entry can be set to expire automatically:

```java
// Expires after 60 seconds
map.put("session-abc", sessionData, 60, TimeUnit.SECONDS);

// Also set max idle time (reset on each access)
map.put("session-abc", sessionData, 60, TimeUnit.SECONDS, 10, TimeUnit.MINUTES);
```

### Map-level TTL (via config)

```java
MapConfig mapConfig = new MapConfig("sessions");
mapConfig.setTimeToLiveSeconds(3600);     // 1 hour default TTL for all entries
mapConfig.setMaxIdleSeconds(600);         // evict if not touched for 10 min

Config config = new Config();
config.addMapConfig(mapConfig);
```

### Eviction Policies

When memory fills up, Hazelcast evicts entries using a configurable policy:

| Policy | Description |
|---|---|
| `LRU` | Evict least recently used entries first |
| `LFU` | Evict least frequently used entries first |
| `RANDOM` | Evict a random entry |
| `NONE` | No eviction (default; entries stay until TTL or manual removal) |

```java
mapConfig.getEvictionConfig()
    .setEvictionPolicy(EvictionPolicy.LRU)
    .setMaxSizePolicy(MaxSizePolicy.PER_NODE)
    .setSize(10_000);  // max 10,000 entries per member
```

---

## 7. Querying and Indexing

You can query map values using a SQL-like predicate language or the Criteria API.

### Predicate API

```java
// Find all orders where status = "PENDING" and amount > 100
Predicate<String, Order> predicate = Predicates.and(
    Predicates.equal("status", "PENDING"),
    Predicates.greaterThan("amount", 100)
);

Collection<Order> results = orders.values(predicate);
```

### SQL API (Hazelcast 5+)

```java
// Register a mapping first (done once)
hz.getSql().execute(
    "CREATE MAPPING orders TYPE IMap " +
    "OPTIONS ('keyFormat'='varchar', 'valueFormat'='java', " +
    "         'valueJavaClass'='com.example.Order')"
);

// Then query
SqlResult result = hz.getSql().execute(
    "SELECT * FROM orders WHERE status = ? AND amount > ?",
    "PENDING", 100
);

for (SqlRow row : result) {
    System.out.println(row.getObject("__key") + " -> " + row.getObject("status"));
}
```

### Adding an Index

Without an index every query scans all entries. Add indexes for frequently queried fields:

```java
mapConfig.addIndexConfig(
    new IndexConfig(IndexType.HASH, "status")         // equality queries
);
mapConfig.addIndexConfig(
    new IndexConfig(IndexType.SORTED, "amount")       // range queries
);
```

---

## 8. Listeners and Events

### Map Entry Listener

React to changes on a map in real time:

```java
map.addEntryListener(new EntryAddedListener<String, Item>() {
    @Override
    public void entryAdded(EntryEvent<String, Item> event) {
        System.out.println("Added: " + event.getKey() + " = " + event.getValue());
    }
}, true /* include value */);
```

Available listener interfaces: `EntryAddedListener`, `EntryUpdatedListener`,
`EntryRemovedListener`, `EntryExpiredListener`, `EntryEvictedListener`,
`MapClearedListener`, `MapEvictedListener`.

### Member (Cluster) Listener

```java
hz.getCluster().addMembershipListener(new MembershipListener() {
    @Override
    public void memberAdded(MembershipEvent e) {
        System.out.println("Member joined: " + e.getMember().getAddress());
    }
    @Override
    public void memberRemoved(MembershipEvent e) {
        System.out.println("Member left: " + e.getMember().getAddress());
    }
});
```

---

## 9. Distributed Locking

Use a `FencedLock` (CP subsystem, strongly consistent) to coordinate across JVMs:

```java
FencedLock lock = hz.getCPSubsystem().getLock("payment-lock");

lock.lock();
try {
    // Only one thread across the entire cluster executes this block
    processPayment();
} finally {
    lock.unlock();
}
```

`ILock` (AP, weaker guarantees) is the older alternative:

```java
ILock lock = hz.getLock("legacy-lock");
if (lock.tryLock(5, TimeUnit.SECONDS)) {
    try { /* critical section */ }
    finally { lock.unlock(); }
}
```

**Important:** always unlock in a `finally` block. Hazelcast automatically releases locks held by a client that disconnects, but explicit release is always safer.

---

## 10. Serialization

Hazelcast must serialize your objects to move them between JVMs.

### Option 1 – `java.io.Serializable` (easiest, slowest)

```java
public class Item implements Serializable { ... }
```

Works out of the box. Good for prototyping.

### Option 2 – `IdentifiedDataSerializable` (fast, verbose)

```java
public class Item implements IdentifiedDataSerializable {
    @Override public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(id);
        out.writeString(name);
    }
    @Override public void readData(ObjectDataInput in) throws IOException {
        id   = in.readString();
        name = in.readString();
    }
    @Override public int getFactoryId() { return 1; }
    @Override public int getClassId()   { return 1; }
}
```

Also register a `DataSerializableFactory` in config.

### Option 3 – `Portable` (supports schema evolution)

Similar to `IdentifiedDataSerializable` but allows adding new fields without breaking existing serialized data. Good when your model changes frequently.

### Option 4 – Custom Serializer (e.g. Kryo, JSON)

```java
SerializerConfig sc = new SerializerConfig()
    .setImplementation(new KryoSerializer())
    .setTypeClass(Item.class);
config.getSerializationConfig().addSerializerConfig(sc);
```

---

## 11. Persistence

By default everything is in memory. Hazelcast offers two persistence mechanisms:

### MapStore / MapLoader (External Database Sync)

Write-through or write-behind to an external store (SQL DB, file, etc.):

```java
public class OrderMapStore implements MapStore<String, Order> {
    @Override
    public void store(String key, Order order) {
        // save to database
    }
    @Override
    public Order load(String key) {
        // load from database when key is not in cache
        return db.findById(key);
    }
    @Override
    public Iterable<String> loadAllKeys() {
        return db.findAllIds();   // pre-load all keys on cluster start
    }
}
```

Register it in config:

```java
MapStoreConfig storeConfig = new MapStoreConfig()
    .setImplementation(new OrderMapStore())
    .setWriteDelaySeconds(0);  // 0 = write-through; >0 = write-behind
mapConfig.setMapStoreConfig(storeConfig);
```

### Persistence (Hot Restart / Tiered Storage)

Enterprise feature. Saves in-memory state to disk so the cluster can restart without data loss and without reloading from an external DB.

---

## 12. Management Center

Management Center is Hazelcast's web UI for monitoring and operating a cluster.

### What you can do

| Section | What it shows |
|---|---|
| **Cluster** | Members, CPU, heap usage, network I/O |
| **Storage → Maps** | All maps, entry counts, memory usage, per-entry browse |
| **Storage → Queues** | Queue depth, throughput |
| **Clients** | Connected clients, operations per second |
| **SQL Browser** | Run SQL queries live against the cluster |
| **WAN Replication** | Status of cross-datacenter replication |
| **Scripting** | Run Groovy/JavaScript on the cluster (disabled by default) |

### Accessing it (this project)

```
http://localhost:8080
```

Management Center is configured to auto-connect to the `dev` cluster via environment variables in `docker-compose.yml`:

```yaml
MC_DEFAULT_CLUSTER=dev
MC_DEFAULT_CLUSTER_MEMBERS=hazelcast:5701
```

To browse your `items` map: **Storage → Maps → items → Browse**.

---

## 13. Spring Boot Integration

### Auto-configuration

Spring Boot detects a `HazelcastInstance` bean and uses it for:
- `@Cacheable` / `@CacheEvict` annotations (Spring Cache abstraction).
- HTTP session storage (with `spring-session-hazelcast`).
- `CacheManager` backed by Hazelcast.

### Using Spring Cache with Hazelcast

```java
// Enable caching
@SpringBootApplication
@EnableCaching
public class App { ... }

// Cache method results
@Service
public class OrderService {

    @Cacheable(value = "orders", key = "#id")
    public Order findById(String id) {
        return expensiveDatabaseCall(id);   // only called on cache miss
    }

    @CachePut(value = "orders", key = "#order.id")
    public Order save(Order order) {
        return db.save(order);
    }

    @CacheEvict(value = "orders", key = "#id")
    public void delete(String id) {
        db.delete(id);
    }
}
```

No Hazelcast API code needed – Spring handles the IMap reads/writes behind the scenes.

### Client Config Bean (what this project uses)

```java
@Configuration
public class HazelcastClientConfig {

    @Bean
    public HazelcastInstance hazelcastInstance() {
        ClientConfig cfg = new ClientConfig();
        cfg.setClusterName("dev");
        cfg.getNetworkConfig().addAddress("localhost:5701");
        return HazelcastClient.newHazelcastClient(cfg);
    }
}
```

Spring Boot picks up the `HazelcastInstance` bean and wires it wherever needed.

---

## 14. Glossary

| Term | Definition |
|---|---|
| **Cluster** | A group of Hazelcast members that form a single logical system |
| **Member / Node** | A JVM process that owns data partitions and participates in the cluster |
| **Client** | A lightweight process that connects to the cluster but owns no data |
| **Partition** | A shard of the total key space; Hazelcast has 271 by default |
| **Backup** | A replica of a partition stored on a different member for fault tolerance |
| **IMap** | Hazelcast's distributed, concurrent, fault-tolerant map |
| **CP Subsystem** | A linearizable (strongly consistent) sub-cluster for locks and atomic structures (based on Raft) |
| **AP Mode** | Eventually consistent behaviour used by IMap, IQueue, etc. |
| **Near Cache** | A client-local cache for hot keys; eliminates network hops on repeat reads |
| **TTL** | Time-to-Live – how long an entry lives before automatic expiry |
| **Eviction** | Automatic removal of entries when memory limits are reached |
| **MapStore** | A plugin that syncs IMap writes to an external database |
| **MapLoader** | A plugin that loads missing keys from an external database on demand |
| **Predicate** | A filter object used to query map values without full scans (when indexed) |
| **Management Center** | The web UI for monitoring and administering a Hazelcast cluster |
| **Hazelcast Jet** | The streaming/batch processing engine built into Hazelcast 5+ |
| **Cluster Name** | A string identifier that separates unrelated clusters on the same network |
| **Split Brain** | A scenario where network failure divides the cluster into isolated sub-clusters |
| **Merge Policy** | The strategy used to reconcile data when a split-brain cluster heals |
| **WAN Replication** | Replicating data between geographically separate clusters |
