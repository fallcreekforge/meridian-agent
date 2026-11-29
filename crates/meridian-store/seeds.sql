-- Required lookup rows. Match by name to preserve existing IDs.

INSERT INTO mer_platform (name)
SELECT 'steam'
WHERE NOT EXISTS (
    SELECT 1
    FROM mer_platform
    WHERE name = 'steam'
);

WITH batch_types (name) AS (
    VALUES ('ingestion'), ('dispatch')
)

INSERT INTO mer_batch_process_type (name)
SELECT batch_types.name
FROM batch_types
WHERE NOT EXISTS (
    SELECT 1
    FROM mer_batch_process_type
    WHERE mer_batch_process_type.name = batch_types.name
);

WITH batch_statuses (name) AS (
    VALUES ('open'), ('closed')
)

INSERT INTO mer_batch_process_status (name)
SELECT batch_statuses.name
FROM batch_statuses
WHERE NOT EXISTS (
    SELECT 1
    FROM mer_batch_process_status
    WHERE mer_batch_process_status.name = batch_statuses.name
);

INSERT INTO mer_delivery_state (name)
SELECT 'pending'
WHERE NOT EXISTS (
    SELECT 1
    FROM mer_delivery_state
    WHERE name = 'pending'
);
