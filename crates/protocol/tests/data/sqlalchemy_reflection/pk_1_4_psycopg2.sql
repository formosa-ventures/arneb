SELECT a.attname
                FROM pg_attribute a JOIN (
                    SELECT unnest(ix.indkey) attnum,
                           generate_subscripts(ix.indkey, 1) ord
                    FROM pg_index ix
                    WHERE ix.indrelid = 1778988401 AND ix.indisprimary
                    ) k ON a.attnum=k.attnum
                WHERE a.attrelid = 1778988401
                ORDER BY k.ord
