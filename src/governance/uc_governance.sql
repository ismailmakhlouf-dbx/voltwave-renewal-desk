-- Unity Catalog governance for the Voltwave Renewal Desk (synthetic data).
-- Run after the Lakeflow pipeline: python3 scripts/run_sql.py src/governance/uc_governance.sql
-- Statements are separated by the run_sql.py delimiter line.

-- 1. Business metadata: domain + layer tags on every schema
ALTER SCHEMA fevm_im_1_catalog.voltwave_landing SET TAGS ('business_domain' = 'Sales', 'vw_solution' = 'renewal_desk', 'layer' = 'bronze', 'zone' = 'landing', 'data' = 'synthetic');
-- @@
ALTER SCHEMA fevm_im_1_catalog.voltwave_bronze SET TAGS ('business_domain' = 'Sales', 'vw_solution' = 'renewal_desk', 'layer' = 'bronze', 'data' = 'synthetic');
-- @@
ALTER SCHEMA fevm_im_1_catalog.voltwave_silver SET TAGS ('business_domain' = 'Sales', 'vw_solution' = 'renewal_desk', 'layer' = 'silver', 'data' = 'synthetic');
-- @@
ALTER SCHEMA fevm_im_1_catalog.voltwave_gold SET TAGS ('business_domain' = 'Sales', 'vw_solution' = 'renewal_desk', 'layer' = 'gold', 'data' = 'synthetic', 'certified' = 'true');
-- @@
-- 2. PII classification on the silver customer entity. (This metastore has a governed 'pii' tag policy limited to ssn/address, so the governed 'classification' policy value 'restricted' is used plus a free-form pii_type tag.)
ALTER MATERIALIZED VIEW fevm_im_1_catalog.voltwave_silver.customers ALTER COLUMN email SET TAGS ('classification' = 'restricted', 'pii_type' = 'email');
-- @@
ALTER MATERIALIZED VIEW fevm_im_1_catalog.voltwave_silver.customers ALTER COLUMN phone_e164 SET TAGS ('classification' = 'restricted', 'pii_type' = 'phone');
-- @@
ALTER MATERIALIZED VIEW fevm_im_1_catalog.voltwave_silver.customers ALTER COLUMN first_name SET TAGS ('classification' = 'restricted', 'pii_type' = 'name');
-- @@
ALTER MATERIALIZED VIEW fevm_im_1_catalog.voltwave_silver.customers ALTER COLUMN last_name SET TAGS ('classification' = 'restricted', 'pii_type' = 'name');
-- @@
-- 3. Masking function: only members of the voltwave_pii_readers group see raw contact details
CREATE OR REPLACE FUNCTION fevm_im_1_catalog.voltwave_gold.mask_contact(v STRING)
RETURNS STRING
COMMENT 'Masks PII unless the caller is in account group voltwave_pii_readers'
RETURN CASE WHEN is_account_group_member('voltwave_pii_readers') THEN v
            ELSE concat(left(v, 2), '***', right(v, 4)) END;
-- @@
-- 4. Governed contact view for the retention team: contact details masked by policy, consent enforced by row filter logic
CREATE OR REPLACE VIEW fevm_im_1_catalog.voltwave_gold.v_retention_contacts
COMMENT 'Consented contacts for at-risk renewals. Email/phone masked by voltwave_gold.mask_contact unless caller is in voltwave_pii_readers (synthetic).'
AS SELECT s.lease_id, s.customer_id, c.first_name,
          fevm_im_1_catalog.voltwave_gold.mask_contact(c.email)      AS email,
          fevm_im_1_catalog.voltwave_gold.mask_contact(c.phone_e164) AS phone,
          s.risk_score, s.risk_band, s.next_best_action, s.days_to_lease_end
   FROM fevm_im_1_catalog.voltwave_gold.renewal_risk_scores s
   JOIN fevm_im_1_catalog.voltwave_silver.customers c USING (customer_id)
   WHERE c.marketing_consent AND s.risk_band IN ('high', 'critical');
-- @@
-- 5. Certify the gold serving assets
ALTER TABLE fevm_im_1_catalog.voltwave_gold.renewal_risk_scores SET TAGS ('certified' = 'true', 'owner_team' = 'customer_data');
-- @@
ALTER TABLE fevm_im_1_catalog.voltwave_gold.renewal_desk SET TAGS ('certified' = 'true', 'serving' = 'lakebase');
-- @@
ALTER TABLE fevm_im_1_catalog.voltwave_gold.retention_offers SET TAGS ('genai' = 'ai_query', 'human_in_the_loop' = 'true');
-- @@
-- 6. Evidence: show the masking policy in action for the current user (not in voltwave_pii_readers)
SELECT lease_id, first_name, email, phone, risk_band FROM fevm_im_1_catalog.voltwave_gold.v_retention_contacts ORDER BY lease_id LIMIT 5;
-- @@
-- 7. Evidence: tags applied
SELECT schema_name, tag_name, tag_value FROM fevm_im_1_catalog.information_schema.schema_tags WHERE schema_name LIKE 'voltwave%' ORDER BY 1, 2;
-- @@
SELECT table_name, column_name, tag_name, tag_value FROM fevm_im_1_catalog.information_schema.column_tags WHERE schema_name = 'voltwave_silver' ORDER BY 1, 2;
-- @@
-- 8. Least-privilege grants for the Renewal Desk app service principal (run after the app exists; replace the id with your app's SP).
--    The app's Genie tab runs as this principal, so it may READ gold only (no bronze/silver, no PII view).
GRANT USE CATALOG ON CATALOG fevm_im_1_catalog TO `eef9652f-6b7a-4e72-a10d-9b2add00bd07`;
-- @@
GRANT USE SCHEMA ON SCHEMA fevm_im_1_catalog.voltwave_gold TO `eef9652f-6b7a-4e72-a10d-9b2add00bd07`;
-- @@
GRANT SELECT ON TABLE fevm_im_1_catalog.voltwave_gold.renewal_risk_scores TO `eef9652f-6b7a-4e72-a10d-9b2add00bd07`;
-- @@
GRANT SELECT ON TABLE fevm_im_1_catalog.voltwave_gold.retention_offers TO `eef9652f-6b7a-4e72-a10d-9b2add00bd07`;
-- @@
GRANT SELECT ON TABLE fevm_im_1_catalog.voltwave_gold.lease_features TO `eef9652f-6b7a-4e72-a10d-9b2add00bd07`;
-- @@
GRANT SELECT ON TABLE fevm_im_1_catalog.voltwave_gold.customer_360 TO `eef9652f-6b7a-4e72-a10d-9b2add00bd07`;
-- @@
GRANT SELECT ON TABLE fevm_im_1_catalog.voltwave_gold.charging_daily TO `eef9652f-6b7a-4e72-a10d-9b2add00bd07`;
-- @@
SHOW GRANTS `eef9652f-6b7a-4e72-a10d-9b2add00bd07` ON SCHEMA fevm_im_1_catalog.voltwave_gold;
-- @@
SHOW GRANTS `eef9652f-6b7a-4e72-a10d-9b2add00bd07` ON TABLE fevm_im_1_catalog.voltwave_gold.renewal_risk_scores;
