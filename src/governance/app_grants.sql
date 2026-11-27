-- Least-privilege Unity Catalog grants for the Renewal Desk app service principal.
-- The app's Genie tab runs as this principal, so it may READ gold only (no bronze/silver, no PII view).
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
