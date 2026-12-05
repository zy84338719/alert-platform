-- 0021 down: drop the topology evidence edges.
BEGIN;
DROP TABLE IF EXISTS network_relations;
COMMIT;
