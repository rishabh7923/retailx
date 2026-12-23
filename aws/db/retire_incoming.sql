-- Run after the new functions pass their rollback probe, in the migration transaction.
DO $$
BEGIN
 IF to_regclass('stage.incoming') IS NOT NULL THEN
   LOCK TABLE stage.incoming IN ACCESS EXCLUSIVE MODE NOWAIT;
   IF EXISTS (SELECT FROM stage.incoming) THEN
     RAISE EXCEPTION 'Pending incoming rows found. Migration cancelled without dropping data.';
   END IF;
   DROP TABLE stage.incoming RESTRICT;
 END IF;
END $$;
