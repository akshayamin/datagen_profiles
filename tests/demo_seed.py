# Databricks notebook source
# MAGIC %md
# MAGIC # Card-banking seed data (dbldatagen core)
# MAGIC
# MAGIC Builds a small star schema in `demo.datagen`, all tables prefixed `demo_`:
# MAGIC
# MAGIC | Table | Rows | Keys |
# MAGIC |---|---|---|
# MAGIC | `demo_dim_customer` | 500 | PK `customer_id` |
# MAGIC | `demo_dim_merchant` | 150 | PK `merchant_id` |
# MAGIC | `demo_fact_card_txn` | 3,000 | PK `txn_id`, FKs `customer_id`, `merchant_id` |
# MAGIC
# MAGIC **Re-running:** the plan has a fixed seed, so every run produces exactly the same rows. Each run drops and
# MAGIC rebuilds the three tables, which also resets their Delta history and any grants set on them. Run one copy at a
# MAGIC time; two overlapping runs rebuild the same tables at the same moment.
# MAGIC
# MAGIC **Where it runs:** as a notebook on serverless or a cluster, or as a plain Python script through Databricks
# MAGIC Connect (`DATABRICKS_CONFIG_PROFILE` selects the workspace). Test queries are in `demo_banking_queries.sql`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Install dbldatagen core
# MAGIC The wheel is built from the GitHub source (0.4.0.post2). The PyPI release (0.4.0.post1) does not include
# MAGIC `dbldatagen.core` yet. `pydantic` is installed explicitly because the package's `[core]` extra doesn't
# MAGIC currently pull it in.

# COMMAND ----------

# MAGIC %pip install --no-index --no-deps ../wheels/dbldatagen-0.4.0.post2-py3-none-any.whl

# COMMAND ----------

try:
    dbutils.library.restartPython()  # noqa: F821 - notebook only; reload Python so the new wheel is importable
except NameError:
    pass  # running as a plain script via Databricks Connect: nothing to restart

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Settings and column helpers
# MAGIC `TARGET`, `PREFIX` and `SEED` are the knobs. Changing `SEED` gives a different but equally reproducible dataset.

# COMMAND ----------

from dbldatagen.core import ColumnSpec, DataGenPlan, ForeignKeyRef, PrimaryKey, TableSpec, generate
from dbldatagen.core.spec import dsl as datagendg
from dbldatagen.core.spec.schema import (
    DataType,
    Exponential,
    ForeignKeyColumn,
    Normal,
    SequenceColumn,
    TimestampColumn,
    ValuesColumn,
    WeightedValues,
    Zipf,
)

TARGET = "demo.datagen"
PREFIX = "demo_"
SEED = 20261028


def weighted(name: str, weights: dict, dtype: DataType = DataType.STRING) -> ColumnSpec:
    """Categorical column: the keys of `weights` are the values, the numbers their relative frequency."""
    values = [{"True": True, "False": False}.get(k, k) if dtype == DataType.BOOLEAN else k for k in weights]
    return ColumnSpec(name=name, dtype=dtype,
                      gen=ValuesColumn(values=values, distribution=WeightedValues(weights=weights)))


def key(name: str, start: int) -> ColumnSpec:
    """Sequential surrogate key: start, start+1, ... (FK columns rebuild these same values)."""
    return ColumnSpec(name=name, gen=SequenceColumn(start=start, step=1))


def date(name: str, start: str, end: str) -> ColumnSpec:
    """DATE column sampled uniformly from [start, end]."""
    return ColumnSpec(name=name, dtype=DataType.DATE, gen=TimestampColumn(start=start, end=end))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The plan
# MAGIC Two dimensions and one fact table. Notes on the distributions:
# MAGIC * **Codes** (`*_cd`, `fraud_flag`) use weighted value lists, so the mix is realistic, e.g. 90% of `resp_cd` are `00` (approved).
# MAGIC * **Foreign keys** use `Zipf(exponent=1.5)`: a few customers and merchants get many transactions and most get a
# MAGIC   handful. The busiest customer has about 4% of transactions and the top 10 about 15%. In this library a *higher*
# MAGIC   exponent means *less* skew (1.2 put 30% of transactions on a single customer). The busiest parents are the
# MAGIC   lowest IDs (`100001`, `500001`, ...).
# MAGIC * **`txn_amt`** is drawn in cents on an integer range with `Exponential(rate=6)` and then scaled to dollars:
# MAGIC   median about $110, 95th percentile about $500, a long tail up to about $2,000. Skewed distributions only shape
# MAGIC   *integer* ranges, which is why the helper column `txn_amt_cents` exists; it is dropped before writing.

# COMMAND ----------

customer = TableSpec(
    name=f"{PREFIX}dim_customer",
    rows=500,
    primary_key=PrimaryKey(columns=["customer_id"]),
    columns=[
        key("customer_id", 100001),
        weighted("customer_segment_cd", {"RTL": 55, "PRM": 25, "SME": 15, "PRV": 5}),  # retail / premier / SME / private
        weighted("risk_rating_cd", {"L": 60, "M": 30, "H": 10}),
        weighted("home_ctry_cd", {"US": 40, "GB": 15, "IN": 15, "CA": 10, "SG": 8, "AE": 7, "BR": 5}),
        # bell curves clamped to the range
        datagendg.integer("credit_score", 300, 850, distribution=Normal(mean=690, stddev=70)),
        datagendg.decimal("annual_income", 12000.0, 500000.0, precision=12, scale=2,
                          distribution=Normal(mean=85000, stddev=35000)),
        date("customer_since_dt", "2005-01-01", "2025-06-30"),
    ],
)

merchant = TableSpec(
    name=f"{PREFIX}dim_merchant",
    rows=150,
    primary_key=PrimaryKey(columns=["merchant_id"]),
    columns=[
        key("merchant_id", 500001),
        datagendg.pattern("merchant_nm", "MRCH-{alpha:5}-{digit:3}"),
        weighted("mcc_cd", {"5411": 22, "5812": 20, "5541": 15, "5999": 13, "5732": 10,
                            "4111": 8, "7011": 7, "4511": 5}),
        # description derived from the code, so the two always agree
        datagendg.expression("mcc_desc", """case mcc_cd
            when '5411' then 'Grocery Stores' when '5812' then 'Restaurants'
            when '5541' then 'Service Stations' when '5999' then 'Misc Retail'
            when '5732' then 'Electronics' when '4111' then 'Commuter Transport'
            when '7011' then 'Hotels & Lodging' when '4511' then 'Airlines' end"""),
        weighted("merchant_ctry_cd", {"US": 45, "GB": 15, "IN": 12, "CA": 10, "SG": 8, "AE": 6, "BR": 4}),
        weighted("channel_cd", {"POS": 60, "ECOM": 35, "MOTO": 5}),
        datagendg.pattern("acquirer_bin", "4{digit:5}"),  # 6-digit card BIN
        date("onboard_dt", "2010-01-01", "2025-06-30"),
    ],
)

fact = TableSpec(
    name=f"{PREFIX}fact_card_txn",
    rows=3000,
    primary_key=PrimaryKey(columns=["txn_id"]),
    columns=[
        key("txn_id", 1),
        # FKs: every value is a real parent key (no orphans); Zipf-skewed towards the lowest IDs
        ColumnSpec(name="customer_id", gen=ForeignKeyColumn(),
                   foreign_key=ForeignKeyRef(ref=f"{PREFIX}dim_customer.customer_id", distribution=Zipf(exponent=1.5))),
        ColumnSpec(name="merchant_id", gen=ForeignKeyColumn(),
                   foreign_key=ForeignKeyRef(ref=f"{PREFIX}dim_merchant.merchant_id", distribution=Zipf(exponent=1.5))),
        datagendg.timestamp("txn_ts", "2024-01-01 00:00:00", "2025-12-31 23:59:59"),
        datagendg.expression("txn_dt", "cast(txn_ts as date)"),
        datagendg.integer("txn_amt_cents", 100, 500000, distribution=Exponential(rate=6.0)),  # $1.00 - $5,000.00
        datagendg.expression("txn_amt", "cast(txn_amt_cents / 100.0 as decimal(12, 2))"),
        weighted("currency_cd", {"USD": 55, "EUR": 15, "GBP": 12, "INR": 10, "SGD": 8}),
        weighted("txn_type_cd", {"PUR": 85, "REF": 6, "CSH": 6, "REV": 3}),  # purchase / refund / cash / reversal
        # 00 approved, 05 do not honour, 51 insufficient funds, 14 invalid card, 54 expired, 91 issuer unavailable
        weighted("resp_cd", {"00": 90, "05": 4, "51": 3, "14": 1, "54": 1, "91": 1}),
        # 05 chip, 07 contactless, 81 e-commerce, 01 manual key entry, 90 magstripe
        weighted("pos_entry_mode_cd", {"05": 35, "07": 30, "81": 25, "01": 5, "90": 5}),
        weighted("fraud_flag", {"False": 98.5, "True": 1.5}, dtype=DataType.BOOLEAN),
    ],
)

plan = DataGenPlan(seed=SEED, tables=[customer, merchant, fact])

# helper columns that are not written to the tables
DROP_COLUMNS = {fact.name: ["txn_amt_cents"]}

COMMENTS = {
    customer.name: "Synthetic cardholder dimension (dbldatagen core seed data)",
    merchant.name: "Synthetic merchant dimension (dbldatagen core seed data)",
    fact.name: "Synthetic card transactions, FKs to demo_dim_customer / demo_dim_merchant",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Generate and write
# MAGIC 1. Drop the existing tables, fact first: its foreign keys reference the dimensions' primary keys.
# MAGIC 2. Write each table in overwrite mode. If a table exists again by the time it is written (for example
# MAGIC    because a second copy of this notebook is running), it is replaced instead of failing with
# MAGIC    `TABLE_OR_VIEW_ALREADY_EXISTS`.
# MAGIC 3. Add Unity Catalog primary/foreign-key constraints. These are informational: Databricks does not enforce
# MAGIC    them, but they show up in Catalog Explorer and help query tools. Any constraint left over from an earlier,
# MAGIC    partial run is dropped first, so adding them never fails.

# COMMAND ----------


def get_spark():
    """The notebook's `spark`, or a serverless Databricks Connect session when run as a script."""
    try:
        return spark  # noqa: F821 - provided by the Databricks notebook runtime
    except NameError:
        from databricks.connect import DatabricksSession
        return DatabricksSession.builder.serverless(True).getOrCreate()


def main():
    session = get_spark()
    dfs = generate(session, plan)  # lazy DataFrames, computed when each table is written

    # 1. children first, so a dimension is never dropped while the fact's FKs still point at it
    for t in (fact, merchant, customer):
        session.sql(f"DROP TABLE IF EXISTS {TARGET}.{t.name}")

    # 2. parents first, so the FK constraints in step 3 have primary keys to reference
    for t in (customer, merchant, fact):
        full = f"{TARGET}.{t.name}"
        (dfs[t.name].drop(*DROP_COLUMNS.get(t.name, []))
            .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            .saveAsTable(full))
        session.sql(f"COMMENT ON TABLE {full} IS '{COMMENTS[t.name]}'")

        # primary-key columns must be NOT NULL before the constraint can be added
        for pk in t.primary_key.columns:
            session.sql(f"ALTER TABLE {full} ALTER COLUMN {pk} SET NOT NULL")
        # CASCADE also removes any leftover FK that references this PK; step 3 re-adds the FKs
        session.sql(f"ALTER TABLE {full} DROP PRIMARY KEY IF EXISTS CASCADE")
        session.sql(f"ALTER TABLE {full} ADD CONSTRAINT {t.name}_pk PRIMARY KEY ({', '.join(t.primary_key.columns)})")

    # 3. one FK constraint per foreign-key column of the fact table
    for col in fact.columns:
        if col.foreign_key:
            parent, parent_col = col.foreign_key.ref.split(".")
            session.sql(f"ALTER TABLE {TARGET}.{fact.name} DROP FOREIGN KEY IF EXISTS ({col.name})")
            session.sql(f"ALTER TABLE {TARGET}.{fact.name} ADD CONSTRAINT {fact.name}_{col.name}_fk "
                        f"FOREIGN KEY ({col.name}) REFERENCES {TARGET}.{parent} ({parent_col})")

    for t in (customer, merchant, fact):
        print(f"{TARGET}.{t.name}: {session.table(f'{TARGET}.{t.name}').count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Run

# COMMAND ----------

if __name__ == "__main__":
    main()
