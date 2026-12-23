-- One transaction covers raw inserts, classification, SCD1 master updates, SCD2 product deltas, and all writes.
CREATE UNIQUE INDEX IF NOT EXISTS sale_key ON stage.sales(transaction_id);
CREATE UNIQUE INDEX IF NOT EXISTS event_key ON stage.customer_activity(event_id);
CREATE UNIQUE INDEX IF NOT EXISTS movement_key ON stage.inventory_movements(movement_id);
CREATE UNIQUE INDEX IF NOT EXISTS customer_key ON stage.customers(customer_id);
CREATE UNIQUE INDEX IF NOT EXISTS store_key ON stage.stores(store_id);
CREATE UNIQUE INDEX IF NOT EXISTS supplier_key ON stage.suppliers(supplier_id);
CREATE UNIQUE INDEX IF NOT EXISTS product_key ON stage.products(product_id,effective_from) NULLS NOT DISTINCT;

CREATE OR REPLACE VIEW audit.outcomes AS
 SELECT file_id,source_row,'accepted' AS disposition FROM stage.sales
 UNION ALL SELECT file_id,source_row,'accepted' FROM stage.customers
 UNION ALL SELECT file_id,source_row,'accepted' FROM stage.products
 UNION ALL SELECT file_id,source_row,'accepted' FROM stage.suppliers
 UNION ALL SELECT file_id,source_row,'accepted' FROM stage.stores
 UNION ALL SELECT file_id,source_row,'accepted' FROM stage.inventory_movements
 UNION ALL SELECT file_id,source_row,'accepted' FROM stage.customer_activity
 UNION ALL SELECT file_id,source_row,CASE WHEN action='updated' THEN 'accepted' ELSE 'duplicate' END AS disposition
           FROM audit.delta_outcome
 UNION ALL SELECT file_id,source_row,disposition FROM quality.exception;

CREATE OR REPLACE FUNCTION stage.start_attempt(a uuid, m text, v text, d date)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 INSERT INTO audit.batch(delivery_date,manifest_key,manifest_version) VALUES(d,m,v)
 ON CONFLICT DO NOTHING;
 INSERT INTO audit.attempt(attempt_id,batch_id,status)
 SELECT a,batch_id,'running' FROM audit.batch WHERE manifest_key=m AND manifest_version=v;
END $$;

CREATE OR REPLACE FUNCTION stage.fail_attempt(a uuid)
RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
 UPDATE audit.attempt SET status='failed',ended_at=clock_timestamp(),error_code='LOAD_FAILED'
 WHERE attempt_id=a AND status='running'
$$;

-- Register files and hold the same transaction lock through classification.
-- Only metadata lives in transaction-local tables. No row payload is staged here.
CREATE OR REPLACE FUNCTION stage.prepare_raw(a uuid, manifest jsonb)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
 b bigint;
BEGIN
 PERFORM pg_advisory_xact_lock(704221);
 SELECT batch_id INTO STRICT b FROM audit.attempt WHERE attempt_id=a AND status='running' FOR UPDATE;
 CREATE TEMP TABLE delivery ON COMMIT DROP AS
 SELECT x.source,x.key,x.version,x.sha256,x.rows AS expected
 FROM jsonb_to_recordset(manifest->'files') x(source text,key text,version text,sha256 text,rows bigint);
 IF NOT EXISTS (SELECT FROM delivery) OR (SELECT coalesce(sum(expected),0) FROM delivery) IS DISTINCT FROM (manifest->>'rows')::bigint
 OR EXISTS(SELECT 1 FROM delivery WHERE source NOT IN
 ('customers','stores','suppliers','products','products_update','sales','customer_activity','inventory_movements'))
 THEN RAISE EXCEPTION 'Bad delivery descriptor'; END IF;
 INSERT INTO audit.file(batch_id,source_name,object_key,object_version,sha256,expected_rows)
 SELECT b,source,key,version,sha256,expected FROM delivery ORDER BY key
 ON CONFLICT (source_name,sha256) DO NOTHING;
 CREATE TEMP TABLE mapped ON COMMIT DROP AS
 SELECT a AS owner_attempt,d.*,f.file_id FROM delivery d JOIN audit.file f ON f.source_name=d.source AND f.sha256=d.sha256
 AND f.expected_rows=d.expected;
 IF (SELECT count(DISTINCT file_id) FROM mapped) <> (SELECT count(*) FROM delivery)
 THEN RAISE EXCEPTION 'Duplicate or inconsistent file in delivery'; END IF;

 CREATE TEMP TABLE fresh ON COMMIT DROP AS
 SELECT m.* FROM mapped m WHERE NOT EXISTS
 (SELECT FROM audit.reconciliation r WHERE r.file_id=m.file_id);
 RETURN coalesce((SELECT jsonb_agg(jsonb_build_object('key',key,'version',version,'file_id',file_id))
                  FROM fresh),'[]'::jsonb);
END $$;

-- Only permit inserts into fresh files registered in this transaction.
CREATE OR REPLACE FUNCTION stage.append_raw(a uuid, fid bigint, first_row bigint, records jsonb)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
 n bigint;
BEGIN
 IF first_row IS NULL OR first_row<1 OR NOT EXISTS (
     SELECT FROM pg_temp.fresh WHERE file_id=fid AND owner_attempt=a
       AND first_row+jsonb_array_length(records)-1<=expected)
 THEN RAISE EXCEPTION 'Unregistered file or invalid row range'; END IF;
 INSERT INTO raw.record(file_id,source_row,payload,parsed_fields)
 SELECT fid,first_row+ord-1,item->>'line',item->'fields'
 FROM jsonb_array_elements(records) WITH ORDINALITY AS r(item,ord)
 WHERE jsonb_typeof(item->'fields')='object';
 GET DIAGNOSTICS n=ROW_COUNT;
 IF n IS DISTINCT FROM jsonb_array_length(records) THEN RAISE EXCEPTION 'Invalid raw row'; END IF;
 RETURN n;
END $$;

CREATE OR REPLACE FUNCTION stage.load_batch(a uuid, manifest jsonb)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET timezone='Asia/Kolkata' AS $$
DECLARE
 src text;
 tab text;
 replay boolean;
 summary jsonb;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_temp.mapped WHERE owner_attempt=a)
    OR NOT EXISTS(SELECT FROM audit.attempt WHERE attempt_id=a AND status='running')
    OR (SELECT sum(expected) FROM pg_temp.mapped) IS DISTINCT FROM (manifest->>'rows')::bigint
 THEN RAISE EXCEPTION 'Batch was not prepared for this attempt'; END IF;
 replay := NOT EXISTS(SELECT FROM fresh);
 IF NOT replay THEN
   IF EXISTS(SELECT FROM fresh f LEFT JOIN raw.record r USING(file_id)
             GROUP BY f.file_id,f.expected HAVING count(r.source_row)<>f.expected
             OR coalesce(max(r.source_row),0)>f.expected OR count(r.parsed_fields)<>f.expected)
   THEN RAISE EXCEPTION 'Missing or extra source rows'; END IF;
   FOREACH src IN ARRAY ARRAY['suppliers','stores','customers','products','products_update',
                              'inventory_movements','customer_activity','sales'] LOOP
     tab := CASE WHEN src='products_update' THEN 'products' ELSE src END;
     CREATE TEMP TABLE candidates ON COMMIT DROP AS
     WITH fields AS (
       SELECT r.file_id,r.source_row,r.parsed_fields AS j
       FROM fresh f JOIN raw.record r USING(file_id) WHERE f.source=src
     ), parsed AS (
       SELECT *, nullif(trim(j->>CASE src WHEN 'sales' THEN 'transaction_id'
          WHEN 'customers' THEN 'customer_id' WHEN 'stores' THEN 'store_id'
          WHEN 'suppliers' THEN 'supplier_id' WHEN 'inventory_movements' THEN 'movement_id'
          WHEN 'customer_activity' THEN 'event_id' ELSE 'product_id' END),'') AS k,
         CASE WHEN j->>'quantity' ~ '^[0-9]+$' AND pg_input_is_valid(j->>'quantity','integer')
           THEN (j->>'quantity')::integer END AS qty,
         CASE WHEN j->>'unit_price' ~ '^[0-9]+([.][0-9]+)?$' THEN (j->>'unit_price')::numeric END AS price,
         CASE WHEN j->>'discount_pct' ~ '^[0-9]+([.][0-9]+)?$' THEN (j->>'discount_pct')::numeric END AS disc,
         CASE WHEN j->>'gross_amount' ~ '^[0-9]+([.][0-9]+)?$' THEN (j->>'gross_amount')::numeric END AS gross,
         CASE WHEN j->>'net_amount' ~ '^[0-9]+([.][0-9]+)?$' THEN (j->>'net_amount')::numeric END AS net
       FROM fields
     )
     SELECT p.file_id,p.source_row,p.k,p.j,
       array_remove(ARRAY[
         CASE WHEN p.k IS NULL THEN 'MISSING_KEY' END,
         CASE WHEN src IN ('sales','inventory_movements') AND s.store_id IS NULL THEN 'UNKNOWN_STORE' END,
         CASE WHEN src IN ('sales','inventory_movements') AND pr.product_id IS NULL THEN 'UNKNOWN_PRODUCT' END,
         CASE WHEN src IN ('sales','customer_activity') AND nullif(p.j->>'customer_id','') IS NOT NULL
                   AND c.customer_id IS NULL THEN 'UNKNOWN_CUSTOMER' END,
         CASE WHEN src='sales' AND NOT coalesce((p.j->>'transaction_ts') ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$'
                 AND pg_input_is_valid(p.j->>'transaction_ts','timestamp'),false) THEN 'INVALID_TIMESTAMP' END,
         CASE WHEN src='sales' AND coalesce(qty,0)<=0 THEN 'INVALID_QUANTITY' END,
         CASE WHEN src='sales' AND price IS NULL THEN 'INVALID_PRICE' END,
         CASE WHEN src='sales' AND (disc IS NULL OR disc>1) THEN 'INVALID_DISCOUNT' END,
         CASE WHEN src='sales' AND (gross IS NULL OR abs(gross-qty*price)>.005) THEN 'INVALID_GROSS' END,
         CASE WHEN src='sales' AND (net IS NULL OR abs(net-gross*(1-disc))>.005) THEN 'INVALID_NET' END,
         CASE WHEN src='sales' AND coalesce(p.j->>'payment_method','') NOT IN ('UPI','Cash','Card','NetBanking') THEN 'INVALID_PAYMENT' END,
         CASE WHEN src='sales' AND coalesce(p.j->>'channel','') NOT IN ('Store','Web','Mobile') THEN 'INVALID_CHANNEL' END,
         CASE WHEN src='inventory_movements' AND (NOT coalesce(pg_input_is_valid(p.j->>'movement_ts','timestamp'),false)
              OR NOT coalesce(pg_input_is_valid(p.j->>'quantity_delta','integer'),false)
              OR coalesce(p.j->>'movement_type','') NOT IN ('ADJUSTMENT','SALE','RECEIPT','RETURN')) THEN 'INVALID_MOVEMENT' END,
         CASE WHEN src='customer_activity' THEN p.j->>'reason' END,
         CASE WHEN src='customer_activity' AND (NOT coalesce(pg_input_is_valid(p.j->>'event_ts','timestamptz'),false)
              OR coalesce(p.j->>'event_type','') NOT IN ('view','checkout','search','add_to_cart')) THEN 'INVALID_EVENT' END,
         CASE WHEN src='customers' AND NOT coalesce(pg_input_is_valid(p.j->>'signup_date','date'),false) THEN 'INVALID_SIGNUP' END,
         CASE WHEN src='stores' AND NOT coalesce(pg_input_is_valid(p.j->>'open_date','date'),false) THEN 'INVALID_OPEN_DATE' END,
         CASE WHEN src IN ('products','products_update') AND sup.supplier_id IS NULL THEN 'UNKNOWN_SUPPLIER' END,
         CASE WHEN src IN ('products','products_update') AND
          (coalesce(p.j->>'list_price','') !~ '^[0-9]+([.][0-9]+)?$' OR coalesce(p.j->>'unit_cost','') !~ '^[0-9]+([.][0-9]+)?$') THEN 'INVALID_PRODUCT_PRICE' END,
         -- For products_update: existing products require a valid effective_from date;
         -- brand-new products may omit effective_from (base version) or provide a valid date.
         CASE WHEN src='products_update' AND (
            (nullif(p.j->>'effective_from','') IS NOT NULL AND NOT coalesce(pg_input_is_valid(p.j->>'effective_from','date'),false))
            OR (nullif(p.j->>'effective_from','') IS NULL AND pr.product_id IS NOT NULL)
         ) THEN 'INVALID_EFFECTIVE_DATE' END
       ],NULL) AS errors
     FROM parsed p LEFT JOIN stage.stores s ON s.store_id=p.j->>'store_id'
       LEFT JOIN (SELECT DISTINCT product_id FROM stage.products) pr ON pr.product_id=p.j->>'product_id'
       LEFT JOIN stage.customers c ON c.customer_id=p.j->>'customer_id'
       LEFT JOIN stage.suppliers sup ON sup.supplier_id=p.j->>'supplier_id';
     CREATE TEMP TABLE ranked ON COMMIT DROP AS
     SELECT *,row_number() OVER w AS rn, first_value(j) OVER w AS winner
     FROM candidates WINDOW w AS (PARTITION BY k,nullif(j->>'effective_from','')
       ORDER BY cardinality(errors),coalesce(j->>'customer_id','')='',file_id,source_row);
     INSERT INTO quality.exception
     SELECT file_id,source_row,CASE WHEN rn>1 AND k IS NOT NULL THEN 'duplicate' ELSE 'rejected' END,
       CASE WHEN rn>1 AND k IS NOT NULL THEN array_prepend(
          CASE WHEN j=winner THEN 'EXACT_DUPLICATE' ELSE 'CONFLICTING_KEY' END,errors) ELSE errors END
     FROM ranked WHERE cardinality(errors)>0 OR (rn>1 AND k IS NOT NULL);

     -- SCD Type 1 upsert for customers, stores, and suppliers.
     IF src='customers' THEN
       INSERT INTO stage.customers
       SELECT (jsonb_populate_record(NULL::stage.customers,
               j || jsonb_build_object('file_id',file_id,'source_row',source_row))).*
       FROM ranked WHERE rn=1 AND cardinality(errors)=0
       ON CONFLICT(customer_id) DO NOTHING;

       WITH incoming AS (
         SELECT (jsonb_populate_record(NULL::stage.customers,
                  r.j || jsonb_build_object('file_id',r.file_id,'source_row',r.source_row))).*
         FROM ranked r WHERE r.rn=1 AND cardinality(r.errors)=0
           AND NOT EXISTS (SELECT FROM stage.customers t WHERE t.file_id=r.file_id AND t.source_row=r.source_row)
       ), updated AS (
         UPDATE stage.customers t
         SET customer_name=i.customer_name,city=i.city,segment=i.segment,signup_date=i.signup_date,email=i.email
         FROM incoming i
         WHERE t.customer_id=i.customer_id
           AND (t.customer_name,t.city,t.segment,t.signup_date,t.email)
               IS DISTINCT FROM (i.customer_name,i.city,i.segment,i.signup_date,i.email)
         RETURNING i.file_id,i.source_row,i.customer_id
       )
       INSERT INTO audit.delta_outcome(file_id,source_row,entity,business_key,action)
       SELECT i.file_id,i.source_row,'customers',i.customer_id,
              CASE WHEN u.file_id IS NOT NULL THEN 'updated' ELSE 'unchanged' END
       FROM incoming i LEFT JOIN updated u ON (u.file_id,u.source_row)=(i.file_id,i.source_row);
     ELSIF src='stores' THEN
       INSERT INTO stage.stores
       SELECT (jsonb_populate_record(NULL::stage.stores,
               j || jsonb_build_object('file_id',file_id,'source_row',source_row))).*
       FROM ranked WHERE rn=1 AND cardinality(errors)=0
       ON CONFLICT(store_id) DO NOTHING;

       WITH incoming AS (
         SELECT (jsonb_populate_record(NULL::stage.stores,
                  r.j || jsonb_build_object('file_id',r.file_id,'source_row',r.source_row))).*
         FROM ranked r WHERE r.rn=1 AND cardinality(r.errors)=0
           AND NOT EXISTS (SELECT FROM stage.stores t WHERE t.file_id=r.file_id AND t.source_row=r.source_row)
       ), updated AS (
         UPDATE stage.stores t
         SET store_name=i.store_name,city=i.city,region=i.region,open_date=i.open_date
         FROM incoming i
         WHERE t.store_id=i.store_id
           AND (t.store_name,t.city,t.region,t.open_date)
               IS DISTINCT FROM (i.store_name,i.city,i.region,i.open_date)
         RETURNING i.file_id,i.source_row,i.store_id
       )
       INSERT INTO audit.delta_outcome(file_id,source_row,entity,business_key,action)
       SELECT i.file_id,i.source_row,'stores',i.store_id,
              CASE WHEN u.file_id IS NOT NULL THEN 'updated' ELSE 'unchanged' END
       FROM incoming i LEFT JOIN updated u ON (u.file_id,u.source_row)=(i.file_id,i.source_row);
     ELSIF src='suppliers' THEN
       INSERT INTO stage.suppliers
       SELECT (jsonb_populate_record(NULL::stage.suppliers,
               j || jsonb_build_object('file_id',file_id,'source_row',source_row))).*
       FROM ranked WHERE rn=1 AND cardinality(errors)=0
       ON CONFLICT(supplier_id) DO NOTHING;

       WITH incoming AS (
         SELECT (jsonb_populate_record(NULL::stage.suppliers,
                  r.j || jsonb_build_object('file_id',r.file_id,'source_row',r.source_row))).*
         FROM ranked r WHERE r.rn=1 AND cardinality(r.errors)=0
           AND NOT EXISTS (SELECT FROM stage.suppliers t WHERE t.file_id=r.file_id AND t.source_row=r.source_row)
       ), updated AS (
         UPDATE stage.suppliers t
         SET supplier_name=i.supplier_name,supplier_city=i.supplier_city,risk_tier=i.risk_tier
         FROM incoming i
         WHERE t.supplier_id=i.supplier_id
           AND (t.supplier_name,t.supplier_city,t.risk_tier)
               IS DISTINCT FROM (i.supplier_name,i.supplier_city,i.risk_tier)
         RETURNING i.file_id,i.source_row,i.supplier_id
       )
       INSERT INTO audit.delta_outcome(file_id,source_row,entity,business_key,action)
       SELECT i.file_id,i.source_row,'suppliers',i.supplier_id,
              CASE WHEN u.file_id IS NOT NULL THEN 'updated' ELSE 'unchanged' END
       FROM incoming i LEFT JOIN updated u ON (u.file_id,u.source_row)=(i.file_id,i.source_row);
     ELSE
       EXECUTE format($insert$
          INSERT INTO stage.%I
          SELECT (jsonb_populate_record(NULL::stage.%I,
                 j || jsonb_build_object('file_id',file_id,'source_row',source_row)
                 || CASE WHEN j->>'customer_id'='' THEN '{"customer_id":"UNKNOWN"}'::jsonb ELSE '{}'::jsonb END)).*
          FROM ranked WHERE rn=1 AND cardinality(errors)=0
          ON CONFLICT DO NOTHING
       $insert$,tab,tab);
       EXECUTE format($dups$
         INSERT INTO quality.exception
         SELECT r.file_id,r.source_row,'duplicate',ARRAY['PREVIOUSLY_LOADED_KEY']
         FROM ranked r WHERE r.rn=1 AND cardinality(r.errors)=0 AND NOT EXISTS
           (SELECT FROM stage.%I t WHERE t.file_id=r.file_id AND t.source_row=r.source_row)
       $dups$,tab);
     END IF;
     DROP TABLE ranked,candidates;
   END LOOP;
 END IF;

 CREATE TEMP TABLE counted ON COMMIT DROP AS
 SELECT o.file_id,o.source_row,min(o.disposition) AS disposition,count(*) AS n
 FROM audit.outcomes o JOIN mapped m USING(file_id) GROUP BY o.file_id,o.source_row;
 IF EXISTS(SELECT FROM counted WHERE n<>1) THEN RAISE EXCEPTION 'Overlapping outcomes'; END IF;
 INSERT INTO audit.reconciliation
 SELECT a,m.file_id,m.expected,count(*) FILTER(WHERE disposition='accepted'),
        count(*) FILTER(WHERE disposition='rejected'),count(*) FILTER(WHERE disposition='duplicate')
 FROM mapped m LEFT JOIN counted USING(file_id) GROUP BY m.file_id,m.expected;
 UPDATE audit.attempt SET status='committed',ended_at=clock_timestamp() WHERE attempt_id=a;
 SELECT jsonb_build_object('attempt',a,'replay',replay,
   'files',(SELECT jsonb_agg(jsonb_build_object('key',m.key,'source',m.source,'rows',r.source_count,
      'accepted',r.accepted,'rejected',r.rejected,'duplicates',r.duplicates) ORDER BY m.key)
     FROM audit.reconciliation r JOIN mapped m USING(file_id) WHERE r.attempt_id=a),
   'raw',(SELECT count(*) FROM raw.record JOIN mapped USING(file_id)),
   'sales',(SELECT count(*) FROM stage.sales),
   'unique_sales',(SELECT count(DISTINCT transaction_id) FROM stage.sales),
   'unknown_customers',(SELECT count(*) FROM stage.sales WHERE customer_id='UNKNOWN'),
   'net',(SELECT sum(net_amount)::text FROM stage.sales),
   'reasons',(SELECT jsonb_object_agg(reason,n) FROM
      (SELECT reason,count(*) n FROM quality.exception JOIN mapped USING(file_id),
         LATERAL unnest(reasons) reason GROUP BY reason) q),
   'delta_outcomes',(SELECT jsonb_object_agg(k,n) FROM
      (SELECT entity||':'||action AS k,count(*) n FROM audit.delta_outcome JOIN mapped USING(file_id)
       GROUP BY entity,action) d)
 ) INTO summary;
 DROP TABLE counted,fresh,mapped,delivery;
 RETURN summary;
END $$;
REVOKE ALL ON FUNCTION stage.start_attempt(uuid,text,text,date),stage.fail_attempt(uuid),
 stage.prepare_raw(uuid,jsonb),stage.append_raw(uuid,bigint,bigint,jsonb),stage.load_batch(uuid,jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION stage.start_attempt(uuid,text,text,date),stage.fail_attempt(uuid),
 stage.prepare_raw(uuid,jsonb),stage.append_raw(uuid,bigint,bigint,jsonb),stage.load_batch(uuid,jsonb) TO retailx_loader;
