SELECT 'CREATE DATABASE loan_origination'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'loan_origination')\gexec

SELECT 'CREATE DATABASE underwriting'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'underwriting')\gexec

SELECT 'CREATE DATABASE fraud'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'fraud')\gexec

SELECT 'CREATE DATABASE notification'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'notification')\gexec

SELECT 'CREATE DATABASE event_ledger'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'event_ledger')\gexec
