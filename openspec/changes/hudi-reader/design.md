## Decisions

### D1: The timeline is read here, not by `hudi-core`

`hudi-core` 0.7.0 (and 0.8.0-rc.2) needs Rust 1.95 and Arrow 59; the workspace
promises 1.89 and has Arrow 60. There is no older version to pin, as for
`delta_kernel`. What a copy-on-write table needs is small: a properties file, the
names of the files in the timeline, and the metadata of a few commits, JSON in
timeline layout 1 and Avro in layout 2.

### D2: A file is in the table if its commit is

A data file's name has its file group and the instant of its commit. The table
has, of each group, the latest file whose commit completed, unless a
`replacecommit` took the group out. A commit that is not in the timeline was
archived if it is older than the first one there (than the first without a
savepoint, as in Hudi: commits after a savepoint may be archived before it).
Unlike in Hudi, one that is pending never counts, however old it is.

### D3: Listing, not the metadata table

The metadata table is a merge-on-read Hudi table in HFiles. Listing the
directory gives the same files. It costs a request per thousand files, once per
commit and node.

Cleaning between the listing of the timeline and that of the files would hide
rows without a trace: the latest file the query may read is gone, and a newer one
is not for it. So the timeline is listed again afterwards, and everything is
repeated if an action that removes files has been added.

### D4: The plan carries the last commit, the pending ones, and a fingerprint

A commit with an earlier instant can complete later, and version 6 does not
record when. So the plan has the last completed instant and the instants before
it that were pending; a node leaves those out even if they have completed since.

The fingerprint is a hash of the columns and file names. A node that finds others
(files were cleaned, a commit was rolled back, the table was created again) fails
instead of reading something else.

### D5: Merge-on-read tables are refused as a whole

One whose log files were all compacted could be read, but whether a query works
would then depend on when it runs.

### D6: Values come from the files, paths only skip

Partition columns are in the data files unless the table says they were dropped.
A path may have something else than the column's value (a key generator made a
day of a timestamp), or may not tell NULL from an empty string, so it is used to
skip files only where there is no doubt.

### D7: Hudi's own columns are shown

Spark and Trino show `_hoodie_*` columns, and hiding them would need a concept of
hidden columns that the other file formats do not have.
