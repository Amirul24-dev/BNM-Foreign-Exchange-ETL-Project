"""BNM daily exchange-rate ETL: extract -> raw (wide) -> mart (long, per rate type)."""
import pandas as pd
from psycopg2.extras import execute_values

URL = "https://data.bnm.gov.my/dataset/exchangerates_daily_0900.parquet"
CURRENCIES = ["USD", "SGD", "EUR", "GBP", "CNY", "JPY"]   # focus list
RATE_TYPES = ["buying", "selling", "middle"]
YEARS_BACK = 5


def extract(url: str = URL) -> pd.DataFrame:
    df = pd.read_parquet(url, storage_options={"User-Agent": "pandas"})
    df["date"] = pd.to_datetime(df["date"]).dt.date
    return df


def filter_window(df: pd.DataFrame, years: int = YEARS_BACK, today=None) -> pd.DataFrame:
    today = pd.Timestamp(today or pd.Timestamp.today()).normalize()
    cutoff = (today - pd.DateOffset(years=years)).date()
    return df[df["date"] >= cutoff].copy()


def to_long(df: pd.DataFrame, currencies=CURRENCIES) -> pd.DataFrame:
    """Wide -> long: (rate_date, rate_type, currency_code, rate). Drops NULL rates."""
    long = df.melt(id_vars=["date", "rate_type"], value_vars=currencies,
                   var_name="currency_code", value_name="rate")
    long = long.rename(columns={"date": "rate_date"}).dropna(subset=["rate"])
    return long[long["rate_type"].isin(RATE_TYPES)]


def load_raw(conn, df: pd.DataFrame) -> int:
    cols = [c.lower() if c not in ("date",) else "rate_date" for c in df.columns]
    cols = ["rate_date" if c == "rate_date" else c for c in cols]
    values = [tuple(None if pd.isna(v) else v for v in row) for row in df.itertuples(index=False)]
    updates = ", ".join(f"{c}=EXCLUDED.{c}" for c in cols if c not in ("rate_date", "rate_type"))
    sql = (f"INSERT INTO raw.bnm_exchange_rates ({', '.join(cols)}) VALUES %s "
           f"ON CONFLICT (rate_date, rate_type) DO UPDATE SET {updates}, _loaded_at = now()")
    with conn.cursor() as cur:
        execute_values(cur, sql, values, page_size=2000)
    conn.commit()
    return len(values)


def upsert_facts(conn, long: pd.DataFrame) -> dict:
    counts = {}
    with conn.cursor() as cur:
        for rt in RATE_TYPES:
            part = long[long["rate_type"] == rt]
            rows = list(part[["rate_date", "currency_code", "rate"]].itertuples(index=False, name=None))
            if rows:
                execute_values(cur,
                    f"INSERT INTO mart.fact_{rt}_rate (rate_date, currency_code, rate) VALUES %s "
                    f"ON CONFLICT (rate_date, currency_code) DO UPDATE "
                    f"SET rate = EXCLUDED.rate, _loaded_at = now()", rows, page_size=2000)
            counts[rt] = len(rows)
    conn.commit()
    return counts


def quality_checks(long: pd.DataFrame) -> None:
    assert not long.empty, "No rows after filtering/unpivot"
    assert set(long["currency_code"]) <= set(CURRENCIES), "Unexpected currency"
    assert (long["rate"] > 0).all(), "Non-positive rate found"
    assert not long.duplicated(["rate_date", "rate_type", "currency_code"]).any(), "Duplicate keys"
