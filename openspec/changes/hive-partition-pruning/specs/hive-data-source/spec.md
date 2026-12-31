## ADDED Requirements

### Requirement: Prune registered Hive partitions before file listing

For a single eligible scan, the engine SHALL remove registered Hive partitions
that a static predicate proves cannot match before any file listing. Local
and distributed execution SHALL use the same retained entries.

#### Scenario: Query selects one registered day

- **GIVEN** a native Hive table with 365 distinct daily locations
- **WHEN** an equality predicate selects one day
- **THEN** the scan properties contain just that day's original entry
- **AND** each source registration lists only that prefix
- **AND** no data file in the other 364 locations is opened

#### Scenario: No partition qualifies

- **WHEN** every registered partition is excluded
- **THEN** the plan retains an explicit empty array and no prefix is listed
- **AND** the scan returns no rows with the expected schema
- **AND** a plain count of the matching rows returns zero

#### Scenario: A filter cannot prove exclusion

- **WHEN** an OR branch depends on a data column or its value is unknown
- **THEN** that branch prevents pruning by the OR expression
- **AND** a separate impossible AND conjunct can still exclude the partition

#### Scenario: A table occurs twice

- **GIVEN** a self-join or union reading different days from the same table
- **WHEN** both scans use the same source registration key
- **THEN** both keep the original partition array and their own row filters

#### Scenario: Join domains arrive during execution

- **WHEN** the scan receives a dynamic filter after source registration
- **THEN** it can skip retained splits without changing the planned split numbering

### Requirement: Report pruning in the operator profile

The profile SHALL distinguish registered partitions removed during planning
from splits skipped during execution.

#### Scenario: Planning and execution both exclude work

- **GIVEN** three partitions with two splits each
- **WHEN** planning removes one partition and a runtime filter skips two remaining splits
- **THEN** the planning event reports three total, two kept and one pruned
- **AND** scan events sum to two skipped splits for that attempt
- **AND** the two splits from the removed partition contribute no scan events
