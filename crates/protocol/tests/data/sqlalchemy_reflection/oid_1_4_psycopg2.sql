SELECT c.oid
            FROM pg_catalog.pg_class c
            LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE (n.nspname = 'default')
            AND c.relname = 'nation' AND c.relkind in
            ('r', 'v', 'm', 'f', 'p')
