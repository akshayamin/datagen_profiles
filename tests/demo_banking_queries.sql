-- =====================================================================================
-- Demo test queries over the demo_ card-banking tables in demo.datagen
--   demo_dim_customer  (PK customer_id)   demo_dim_merchant (PK merchant_id)
--   demo_fact_card_txn (PK txn_id, FK customer_id, FK merchant_id)
-- Code reference:
--   resp_cd:            00 approved, 05 do not honour, 51 insufficient funds, 14 invalid card,
--                       54 expired card, 91 issuer unavailable
--   txn_type_cd:        PUR purchase, REF refund, CSH cash advance, REV reversal
--   pos_entry_mode_cd:  05 chip, 07 contactless, 81 e-commerce, 01 manual key entry, 90 magstripe
--   risk_rating_cd:     L / M / H        customer_segment_cd: RTL / PRM / SME / PRV
-- =====================================================================================

USE CATALOG demo_tests;
USE SCHEMA datagen;

-- -------------------------------------------------------------------------------------
-- Q1. No join, filter on codes
--     Declined card-not-present purchases (e-commerce or key-entered), by decline reason.
-- -------------------------------------------------------------------------------------
SELECT
  resp_cd,
  pos_entry_mode_cd,
  COUNT(*)               AS txn_cnt,
  SUM(txn_amt)           AS declined_amt,
  ROUND(AVG(txn_amt), 2) AS avg_amt
FROM demo_fact_card_txn
WHERE txn_type_cd = 'PUR'
  AND resp_cd IN ('05', '51', '14', '54', '91')
  AND pos_entry_mode_cd IN ('81', '01')
GROUP BY resp_cd, pos_entry_mode_cd
ORDER BY txn_cnt DESC;

-- -------------------------------------------------------------------------------------
-- Q2. Join on keys
--     Spend by customer segment and merchant category (fact -> both dimensions).
-- -------------------------------------------------------------------------------------
SELECT
  c.customer_segment_cd,
  m.mcc_cd,
  m.mcc_desc,
  COUNT(*)                      AS txn_cnt,
  COUNT(DISTINCT f.customer_id) AS customers,
  SUM(f.txn_amt)                AS total_amt
FROM demo_fact_card_txn f
JOIN demo_dim_customer  c ON f.customer_id = c.customer_id
JOIN demo_dim_merchant  m ON f.merchant_id = m.merchant_id
GROUP BY c.customer_segment_cd, m.mcc_cd, m.mcc_desc
ORDER BY total_amt DESC;

-- -------------------------------------------------------------------------------------
-- Q3. Join on keys + filter on codes
--     Medium/high-risk cardholders transacting in travel MCCs (airlines, hotels) at foreign
--     merchants: approval vs decline and fraud counts.
-- -------------------------------------------------------------------------------------
SELECT
  c.risk_rating_cd,
  m.mcc_desc,
  CASE WHEN f.resp_cd = '00' THEN 'APPROVED' ELSE 'DECLINED' END AS outcome,
  COUNT(*)                                                     AS txn_cnt,
  SUM(CASE WHEN f.fraud_flag THEN 1 ELSE 0 END)                AS fraud_cnt,
  SUM(f.txn_amt)                                               AS total_amt
FROM demo_fact_card_txn f
JOIN demo_dim_customer  c ON f.customer_id = c.customer_id
JOIN demo_dim_merchant  m ON f.merchant_id = m.merchant_id
WHERE c.risk_rating_cd IN ('M', 'H')
  AND m.mcc_cd IN ('4511', '7011')
  AND m.merchant_ctry_cd <> c.home_ctry_cd
GROUP BY c.risk_rating_cd, m.mcc_desc, outcome
ORDER BY CASE c.risk_rating_cd WHEN 'H' THEN 1 ELSE 2 END, m.mcc_desc, outcome;

-- -------------------------------------------------------------------------------------
-- Q4. Date range filter
--     Daily volume and approval rate for Q1 2025.
-- -------------------------------------------------------------------------------------
SELECT
  txn_dt,
  COUNT(*)                                                        AS txn_cnt,
  SUM(txn_amt)                                                    AS total_amt,
  ROUND(AVG(CASE WHEN resp_cd = '00' THEN 1.0 ELSE 0.0 END), 3)   AS approval_rate
FROM demo_fact_card_txn
WHERE txn_dt BETWEEN DATE'2025-01-01' AND DATE'2025-03-31'
GROUP BY txn_dt
ORDER BY txn_dt;
