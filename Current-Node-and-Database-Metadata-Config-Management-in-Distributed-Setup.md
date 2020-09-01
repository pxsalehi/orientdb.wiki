This document only addresses cluster membership and metadata/configuration management. DDL/DML commands in distributed setup, do not follow this approach.

The distributed setup relies on Hazelcast (HC) locks and maps to maintain the following information about the cluster:
- Nodes that are in the cluster
- Which nodes are active
- Metadata about each node in the cluster
- Configuration for distributed databases
- Status of each distributed database 
- DB sync and cluster sync tasks 

A lot of metadata is stored locally on each server and distributed locking and Hazelcast event listeners are used on each node to locally maintain a copy of this metadata (`OHazelcastDistributedMap`).

The `orientdb` HC map contains the following entries:

- `registeredNodes` entry contains a JSON with IDs and names of nodes that are part of the cluster. Upon joining the cluster, each node updates this entry. After joining, each node maintains its own local copy of this entry which is updated by listening to HC map events.

- One `node.nodeUUID` entry for each node in the cluster which contains metadata about the node such as name, status, list of databases managed, etc.

- One `database.dbName` for each distributed database which contains the distributed configuration for that database.

- One `dbstatus.nodeName.dbName` which is the `DB_STATUS` (available, offline, etc.) for each node and each database it manages. 

- One `deploydb.dbName` and `deploycluster.dbName.clusterName` for each database and database cluster used to keep track of running database sync and cluster sync tasks, presumably to prevent a node to serve duplicate sync requests.

Furthermore, the following HC locks are used:

- `orientdb.registeredNodes` is only used during the startup of a node, and is acquired to update the `registeredNodes` map entry. Its only purpose is to prevent parallel updates to the map entry of the same name. 

- One entry named after each database (`dbname`) for each distributed database in the cluster, which is used to prevent parallel execution of the following operations on the database in the cluster:

  - **Reassign cluster ownership**: Called when a node joins or leaves the cluster. The lock is required to ensure that only one node performs the reassignment of clusters or creation of new ones. This operation results in an update to distributed config of a DB which gets sent to other nodes by storing it in the MAP and sending an `OUpdateDatabaseConfigurationTask` to all other servers. Any master getting the lock afterwards, results in producing the same config for the DB. The new config is saved to the IMap and 'pushed' to other masters which simply replace their local DB config.
  
  - **Install database**: Triggers a full/delta sync. Gets called, e.g. when there is an update in the HazelcastMap indicating a new entry, or transactions cannot commit and resort to re-installing the database.
    - **installDatabaseOnLocalNode** and **installResponseNewDeltaSync** also used in this context. 
  - **loadLocalDatabases**: Happens at node startup and can result in distribute DB config change.
  - **removeNodeFromConfiguration**
  - **checkNodeInConfiguration/registerNewDatabaseIfNeeded**: Once a node loads its local version of a distributed database, it will add itself as one of the nodes/masters for that database.
  - **Drop database**
  - **createClusters**: Creating clusters for a distributed database, which changes the DB config for the distributed database, and therefore must be synchronized and propagated to other nodes. **installClustersOfClass** also relies on this.
    - Class cluster operations need the lock since they change the distributed config of the database.
  - **OSchemaDistributed.acquireSchemaWriteLock**

---

##### Limitations of the current HC map

In case of a network partition, each side of the partition maintains a separate copy of the map, rather than preventing updates on the smaller side of the partition. After the partitions join, an HC merge strategy is used to merge different copies of the map. In `OHazelcastDistributedMap`, an HC map is used with a merge strategy named `OHazelcastMergeStrategy` which in case of conflict of entries, always returns the local value. Composite values such as `registeredNodes` are not merged together. 

HC also offers a split-brain protection mechanism (which we are not using), which requires to hardcode number of cluster members, and it takes effect only AFTER (depending on how long it takes to detect some servers are not reachable) a split-brain has happened, meaning there is still a window of time where nodes can have different views on number of nodes in the cluster.

##### Limitations of the current HC lock
  
Currently, we are using a distributed lock implementation of Hazelcast which does not guarantee mutual exclusive access as it is impacted by split-brain problems. All operations that rely on `ODistributedAbstractPlugin.executeInDistributedDatabaseLock` and `OHazelcastLockManager.acquireExclusiveLock` are impacted by this problem.

Hazelcast 3.12 and later provide a 'CP subsystem' that has a `FencedLock` implementation that allows using a fencing technique to ensure exclusive access. In fencing, a client first acquires a lock and for each request that is sent inside this lock (e.g. to another node/service), a fencing token is also sent. The service accepts only requests with fencing tokens that are monotonically increasing. To be able to correctly use the HC `FencedLock` to guarantee exclusive access, we need to ensure the following two requirements:
  
  - Add cluster nodes into an HC CP group. Currently, HC doesn't allow runtime changes to the size of the CP groups, which means number of nodes in the cluster must be fixed and changes to it requires a full cluster restart.
  - In order to prevent simultaneous lock ownership, all operations done within the lock must be sent as a request (carrying the lock fencing token) to one node which can keep track of the tokens and rejects old tokens, thereby ensuring exclusive access to the resource even during network partitions.
  
#### Some of the potential problems with using an AP lock and a simple merge strategy

One potential problem is inconsistent local copies of `registeredNodes`. For example, `getNodeNameById(id)` is used to look up the node ID which is included in `ODistributedRequest` to find the node name. This node name is used to fetch the `ORemoteServerController` which is used to send back responses to the request. This means having inconsistent `registerednodes` entry on different nodes can result in looking up the 'wrong' node with an ID! In the following example, nodes `s1` to `s4` join the cluster in the order from left to right. After the second node joins, a network parition happens and two nodes that will join are located on a different partition, do not know the HC map entry exists and create a new entry. the HC map will have two different versions due to a network partition and concurrent updates which do not get resolved after partitions join. Each of the groups `s1`, `s2` and `s3`, `s4` have different views of the cluster members and their IDs.

```
                                ||
                                ||
                different copies of registeredNodes
               HC map entry during a network partition
                                ||
           +----------------+   ||   +----------------+
             nodeName<->id      ||     nodeName<->id
                                ||
               s1:0, s2:1       ||       s3:0, s4:1
                                ||
                                ||

     s1              s2                 s3              s4
+------------+  +------------+     +------------+  +------------+     
  s1:0, s2:1      s1:0, s2:1         s3:0, s4:1      s3:0, s4:1       local state based on
                                                                      the HC map entry

```

Also the `reloadRegisteredNodes` which is called in case of an update to the `registeredNodes` entry, doesn't merge the list of servers but rather simply replaces local copy of the list with the HC map entry content. If after an update which happens during a network partition, the update event reaches other side of the partition (meanwhile network partitions have joined), both side simply switch their views which is still inconsistent.

Similar use of the node ID in `ONetworkProtocolBinary.java:672` can also result in a node including its own ID in a request which means a different node on another server!

There may or may not be other workarounds in the code that can fix such inconsistencies (e.g. `OClusterHealthChecker`), however, at best these can only reduce the window of time an inconsistent view of cluster membership exists and cannot prevent it.

Another issue is `ODistributedAbstractPlugin.getAvailableNodes` and `activeNodes` and their dependency on the locks and the map entry.
                 
Each node maintains its own list of available cluster members (`activeNodes`). This list is consulted when sending distributed requests and if the sending node doesn't have a node in its local list, it will not send the request to the node. It is also used in quorum calculation (`distributedCommitV1`).
                  
On each node `activeNodes` is maintained using listeners to the update events for the `node.*` entries in the HC map.
                 
It is not clear what is the guarantee that HC provides for the Map update events, however, the delay (potentially long) of the event reaching the listener and taking effect leads to losing strong consistency guarantee for the cluster membership and database metadata maintained in the HC map.   

