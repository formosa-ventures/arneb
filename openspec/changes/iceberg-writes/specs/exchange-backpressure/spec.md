## ADDED Requirements

### Requirement: Result sink back-pressure on the coordinator
When a distributed query's result goes to a sink, the coordinator SHALL wait until the sink is ready before it takes the next batch, as local execution does. A lost worker, a task failure or a cancel SHALL still end the query while it waits.

#### Scenario: Slow sink
- **WHEN** the sink takes batches more slowly than the workers produce them
- **THEN** the batches waiting on the coordinator SHALL stay bounded

#### Scenario: Worker lost while waiting
- **WHEN** a worker is lost while the coordinator waits for the sink
- **THEN** the query SHALL fail, or be retried, as it would without the wait
