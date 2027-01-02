## ADDED Requirements

### Requirement: Dynamic filters for numeric keys of any exact type
A hash join or semi join SHALL send its build keys to the probe side's scan when
the keys are integers or decimals, also when the two sides differ in type and the
type they are compared in holds every value of both. The values SHALL have the type
of the column they filter. No row that the join would return SHALL be dropped.

#### Scenario: DECIMAL keys
- **WHEN** two tables are joined on `DECIMAL(10,0)` columns and the build side has 5 keys
- **THEN** the probe side's scan gets those 5 values

#### Scenario: BIGINT and DECIMAL
- **WHEN** a BIGINT column is joined with a `DECIMAL(12,2)` column whose keys are 3.00, 4.50 and 9.00
- **THEN** the scan of the BIGINT column gets 3 and 9

#### Scenario: A cast that can overflow
- **WHEN** the type the keys are compared in may not hold every value of the probe column
- **THEN** no filter is sent

#### Scenario: Too many keys
- **WHEN** the build side has more than 20,000 different DECIMAL keys
- **THEN** no list of them is sent
