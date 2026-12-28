# Rules for delaymesh-cluster

In addition to the [rules of the repository](../AGENTS.md). The design is in the [technical design, section 6](../docs/init/03-technical-design.md#6-集群协调), the details in the specs of iterations [05](../docs/specs/m1-core/05-etcd-metadata.md) and [07](../docs/specs/m1-core/07-membership-election.md).

**State instead of events**

- Decide from the complete state in the mirror, never from single events: they may be combined, repeated or missing. This applies to the Controller, the registration and the roles of this node alike.
- `ControllerPlanner` and `MetadataPlanner` have no side effects: a `ClusterState` and the `TermMetadata` go in, `Change`s come out. New duties of the Controller belong there, with a test of the output.
- Read the state from `StateReader` at the beginning of each step. Never keep it for the next one, and never pass it to another thread.
- A lost connection is not a change. It neither stops a time wheel nor ends the role of the Controller.

**Writes to ETCD**

- Every write of the Controller goes through `DefaultClusterController.commit`, which adds the term. `ChangeBuilder` adds the condition for every key.
- Every new Leader gets a greater epoch, even if it is the same node.
- Active time wheels and the hash ring only change in the same transaction. `ChangeBuilder` takes care of it.
- When a write fails or its result is not known, do not send it again. Calculate again from the mirror, after a change or a pause.
- Update records with the methods of `TimeWheelRecord`, which keep the Follower and the fields of newer versions.
- A time wheel gets no Leader before the storage knows it.
- Never overwrite what cannot be read in ETCD, and never calculate with the earlier value that the mirror may still show. `TermMetadata` tells what to skip. After the repair, the storage is read again before the time wheel gets a Leader.
- Do not restore time wheels that ETCD has lost during a term. Only the next Controller does it.

**Threads**

- What repeats runs as a `SerialTask`. The fields that only its action uses need no lock.
- The threads that the mirror uses for its listeners only request a task. They never call ETCD, the storage or a `LeadershipListener`.
- `LeadershipListener`s are only called by `LocalRole`, through `RoleListeners`.
- `ClusterModule.close` has 15 seconds, also when nothing responds: up to 5 for the Controller, 5 for all time wheels together, and the rest for the lease and the connections.
- The types of jetcd stay in the package `etcd`.

**Tests**

- `TestCluster` runs several nodes with an ETCD in memory, whose leases only expire when the test says so. Use `HookedStore` to let a transaction fail or to stop in the middle of it.
- Only `ClusterIT` and the tests of `etcd` need Docker.
