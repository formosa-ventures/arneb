import { defineConfig } from 'vitepress'

// https://vitepress.dev/reference/site-config
export default defineConfig({
  title: 'Arneb',
  description: 'One SQL engine, from your laptop to a cluster: Trino SQL in Rust on Apache Arrow',
  base: '/',
  // Internal planning docs, not part of the site.
  srcExclude: ['superpowers/**'],

  themeConfig: {
    nav: [
      { text: 'Story', link: '/story/' },
      { text: 'Guide', link: '/guide/introduction' },
      { text: 'SQL Reference', link: '/sql/overview' },
      { text: 'Connectors', link: '/connectors/overview' },
      { text: 'Architecture', link: '/architecture/overview' },
      { text: 'Performance', link: '/guide/performance' },
      {
        text: 'v0.3.11', // x-release-please-version
        items: [
          { text: 'Release notes', link: 'https://github.com/formosa-ventures/arneb/releases' },
          { text: 'Changelog', link: 'https://github.com/formosa-ventures/arneb/blob/main/CHANGELOG.md' },
          { text: 'Contributing', link: 'https://github.com/formosa-ventures/arneb/blob/main/docs/contributing.md' }
        ]
      }
    ],

    sidebar: {
      '/guide/': [
        {
          text: 'Start',
          items: [
            { text: 'Introduction', link: '/guide/introduction' },
            { text: 'Install', link: '/guide/install' },
            { text: 'Quickstart', link: '/guide/quickstart' }
          ]
        },
        {
          text: 'Without a Server',
          items: [
            { text: 'SQL from the Command Line', link: '/guide/sql-cli' },
            { text: 'Embedding in Rust', link: '/guide/embedding' },
            { text: 'Python', link: '/guide/python' },
            { text: 'MCP Server', link: '/guide/mcp' }
          ]
        },
        {
          text: 'Run a Server or Cluster',
          items: [
            { text: 'Configuration', link: '/guide/configuration' },
            { text: 'Distributed Mode', link: '/guide/distributed' },
            { text: 'Kubernetes', link: '/guide/kubernetes' },
            { text: 'Access Control', link: '/guide/access-control' },
            { text: 'Observability', link: '/guide/observability' },
            { text: 'Admin from the Command Line', link: '/guide/admin-cli' },
            { text: 'Production Checklist', link: '/guide/production-checklist' }
          ]
        },
        {
          text: 'Connect',
          items: [
            { text: 'Client Compatibility', link: '/guide/clients' },
            { text: 'Trino Clients', link: '/guide/trino-clients' },
            { text: 'HTTP API', link: '/guide/http-api' }
          ]
        },
        {
          text: 'Measure',
          items: [
            { text: 'Performance', link: '/guide/performance' }
          ]
        }
      ],
      '/story/': [
        {
          text: 'The Story',
          items: [
            { text: 'Overview and Timeline', link: '/story/' },
            { text: 'Phase 1 — One Node', link: '/story/phase-1' },
            { text: 'Phase 2 — Many Nodes', link: '/story/phase-2' },
            { text: 'Phase 3 — A Team, and Beyond', link: '/story/phase-3' },
            { text: 'Roadmap', link: '/story/roadmap' }
          ]
        }
      ],
      '/sql/': [
        {
          text: 'SQL Reference',
          items: [
            { text: 'Overview', link: '/sql/overview' },
            { text: 'Expressions', link: '/sql/expressions' },
            { text: 'Functions', link: '/sql/functions' },
            { text: 'Advanced', link: '/sql/advanced' },
            { text: 'Reading Files', link: '/sql/files' }
          ]
        }
      ],
      '/connectors/': [
        {
          text: 'Connectors',
          items: [
            { text: 'Overview', link: '/connectors/overview' },
            { text: 'File Connector', link: '/connectors/file' },
            { text: 'Object Store', link: '/connectors/object-store' },
            { text: 'Hive', link: '/connectors/hive' },
            { text: 'Iceberg', link: '/connectors/iceberg' },
            { text: 'Delta Lake', link: '/connectors/delta' },
            { text: 'Hudi', link: '/connectors/hudi' },
            { text: 'PostgreSQL', link: '/connectors/postgresql' },
            { text: 'MySQL', link: '/connectors/mysql' },
            { text: 'ClickHouse', link: '/connectors/clickhouse' },
            { text: 'SQL Server', link: '/connectors/sqlserver' },
            { text: 'Oracle', link: '/connectors/oracle' },
            { text: 'Kafka', link: '/connectors/kafka' },
            { text: 'MongoDB', link: '/connectors/mongodb' },
            { text: 'Elasticsearch and OpenSearch', link: '/connectors/elasticsearch' }
          ]
        }
      ],
      '/architecture/': [
        {
          text: 'Architecture',
          items: [
            { text: 'Overview', link: '/architecture/overview' }
          ]
        }
      ]
    },

    socialLinks: [
      { icon: 'github', link: 'https://github.com/formosa-ventures/arneb' }
    ],

    search: {
      provider: 'local'
    }
  }
})
