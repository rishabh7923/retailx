-- Always execute under a savepoint and roll back, including after success.
DO $$
DECLARE
 a uuid := gen_random_uuid();
 token text := a::text;
 doc jsonb;
 fid bigint;
 result jsonb;
 rows_json jsonb;
BEGIN
 doc := jsonb_build_object('rows',3,'files',jsonb_build_array(jsonb_build_object(
     'source','suppliers','key',token,'version',token,'rows',3,
     'sha256',encode(sha256(convert_to(token,'UTF8')),'hex'))));
 PERFORM stage.start_attempt(a,token,token,current_date);
 fid := (stage.prepare_raw(a,doc)->0->>'file_id')::bigint;
 rows_json := jsonb_build_array(jsonb_build_object('line',token||',Probe,Delhi,Low',
     'fields',jsonb_build_object('supplier_id',token,'supplier_name','Probe','supplier_city','Delhi','risk_tier','Low')));
 PERFORM stage.append_raw(a,fid,1,rows_json);
 BEGIN
   PERFORM stage.load_batch(a,doc);
   RAISE EXCEPTION 'Incomplete delivery was accepted';
 EXCEPTION WHEN raise_exception THEN
   IF SQLERRM <> 'Missing or extra source rows' THEN RAISE; END IF;
 END;
 PERFORM stage.append_raw(a,fid,2,rows_json || '[{"line":",Invalid,Delhi,Low","fields":{"supplier_id":""}}]'::jsonb);
 result := stage.load_batch(a,doc);
 IF result->>'raw' IS DISTINCT FROM '3' OR NOT (result->'files'->0 @> '{"accepted":1,"duplicates":1,"rejected":1}'::jsonb)
 THEN RAISE EXCEPTION 'Unexpected classification'; END IF;
 a := gen_random_uuid();
 PERFORM stage.start_attempt(a,token,token,current_date);
 IF stage.prepare_raw(a,doc) IS DISTINCT FROM '[]'::jsonb THEN RAISE EXCEPTION 'Replay requested raw rows'; END IF;
 result := stage.load_batch(a,doc);
 IF result->>'replay' IS DISTINCT FROM 'true' OR result->>'raw' IS DISTINCT FROM '3'
 THEN RAISE EXCEPTION 'Unexpected replay result'; END IF;
END $$;
