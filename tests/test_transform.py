import datetime as dt
import pandas as pd
from include.etl.bnm_etl import filter_window, to_long, quality_checks

def fake():
    cols = "USD EUR JPY GBP SGD AUD CAD CNY CHF THB IDR VND KHR MMK PHP BND KRW HKD TWD INR PKR NPR SAR AED EGP NZD XDR".split()
    rows = []
    for d in [dt.date(2020, 1, 2), dt.date(2023, 6, 1), dt.date(2025, 11, 28)]:
        for rt in ["buying", "selling", "middle"]:
            r = {"date": d, "rate_type": rt, **{c: 4.5 for c in cols}}
            if rt == "middle": r["JPY"] = None
            rows.append(r)
    return pd.DataFrame(rows)

def test_pipeline_shape():
    df = filter_window(fake(), today="2025-11-30")
    assert df["date"].min() == dt.date(2023, 6, 1)          # 2020 row dropped (>5y)
    long = to_long(df); quality_checks(long)
    assert set(long.columns) == {"rate_date", "rate_type", "currency_code", "rate"}
    assert len(long) == 2 * (6 + 6 + 5)                     # middle JPY NULL dropped
