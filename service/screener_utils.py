import math
from datetime import timedelta, datetime
import time
from django.db.models import Max
import datetime as dtime
import yfinance as yf
from django.db import transaction, IntegrityError
from service.constants import index_yfinance_symbols
from service.models import HistoricalData, Stock, StockFundamentalsData, BreakoutSoonWeekly, IPOData, \
    BreakoutSoonData, DailyBreakoutData, CalculatedMetrics, MarketTrendWeekly, MarketTrendDaily, ReversalData, \
    ThirtyDaySectorData
from django.utils import timezone
import numpy as np
import pandas as pd


def parse_downloaded_data(downloaded_data):
    parsed_data = {}
    if downloaded_data is not None and not downloaded_data.empty:
        # Loop through the tickers in the downloaded data
        for ticker in downloaded_data.columns.levels[0]:

            # Extract the latest close value for the ticker (using the last available data)
            latest_close_series = downloaded_data[ticker]['Close'].iloc[-1]

            # Check if the latest_close_series is a single value
            if isinstance(latest_close_series, (np.float64, float)):  # Ensuring it's already a float
                latest_close = float(latest_close_series)
            else:  # If it's still a series, get the first value
                latest_close = float(latest_close_series.values[0]) if isinstance(latest_close_series,
                                                                                  pd.Series) else float(
                    latest_close_series)

            # Store the ticker and its latest close value in the dictionary
            parsed_data[ticker] = latest_close

    return parsed_data


# def save_to_json_file(data, file_path):
#     def json_serializer(obj):
#         if isinstance(obj, datetime):
#             return obj.isoformat()  # Convert datetime to string in ISO format
#         raise TypeError(f"Type {type(obj)} not serializable")
#
#     with open(file_path, 'w') as json_file:
#         json.dump(data, json_file, indent=4, default=json_serializer)

def get_filtered_data():
    response_data = []

    # Step 1: Fetch data for the last 90 days
    end_date = datetime.now()
    start_date = end_date - timedelta(days=90)

    # For specific months (6,5,4,3,12,24 months ago):
    months_ago_dates = {
        "6m": end_date - timedelta(days=6 * 30),
        "5m": end_date - timedelta(days=5 * 30),
        "4m": end_date - timedelta(days=4 * 30),
        "3m": end_date - timedelta(days=3 * 30),
        "12m": end_date - timedelta(days=12 * 30),
        "24m": end_date - timedelta(days=24 * 30),
    }

    # 1a) Query HistoricalData for the 90-day window
    historical_qs = HistoricalData.objects.filter(
        period='5y',
        interval='1d',
        datetime__range=[start_date, end_date]
    ).select_related('stock')

    if not historical_qs.exists():
        print("No historical data found in the last 90 days.")
        return response_data

    # 1b) Convert the 90-day QuerySet to a DataFrame
    main_records = []
    for row in historical_qs.iterator():
        main_records.append({
            'stock_id': row.stock_id,
            'datetime': row.datetime,
            'close_price': row.close_price,
            'volume': row.volume,
            'symbol': row.stock.ticker,  # or row.stock.ticker, if you prefer
        })
    df_main = pd.DataFrame(main_records)
    if df_main.empty:
        print("No data in DataFrame for the last 90 days.")
        return response_data

    # Sort by datetime ascending
    df_main.sort_values('datetime', inplace=True)

    # 2) We also fetch monthly data for the specified months
    monthly_qs = HistoricalData.objects.filter(
        datetime__in=months_ago_dates.values()
    ).select_related('stock')

    # Build a dict {stock_id: [list_of_closes_on_those_months]}
    monthly_closes = {}
    for row in monthly_qs.iterator():
        monthly_closes.setdefault(row.stock_id, []).append(row.close_price)

    # 3) Group the 90-day DataFrame by stock_id
    grouped = df_main.groupby('stock_id')

    for stock_id, grp in grouped:
        # grp is the subset of rows for this stock
        # Sort by datetime just to be safe (though we already sorted above)
        grp = grp.sort_values('datetime')

        if grp.empty:
            continue

        # The earliest record in the 90-day range
        earliest_row = grp.iloc[0]
        # The latest record in the 90-day range
        latest_row = grp.iloc[-1]

        earliest_close = earliest_row['close_price']
        latest_close = latest_row['close_price']

        # 4) Calculate % change
        if earliest_close > 0:
            pct_change = ((latest_close - earliest_close) / earliest_close) * 100
        else:
            pct_change = 0

        # 5) Calculate SMA for the last 20 days (volume-based).
        #    We'll just take the last 20 rows from this group
        if len(grp) < 20:
            # Not enough data to do 20-day SMA
            continue
        last_20 = grp.iloc[-20:]
        sma_volume_20 = last_20['volume'].mean()

        # 6) Market cap
        #    If you want it, fetch from fundamentals:
        mc_entry = StockFundamentalsData.objects.filter(stock_id=stock_id, metric_name='market_cap').first()
        if mc_entry and mc_entry.value:
            market_cap = float(mc_entry.value)
        else:
            market_cap = 0

        # 7) Check monthly closes: if ANY monthly close is > 0 => skip
        closes_in_months = monthly_closes.get(stock_id, [])
        # Original code: skip if not all closes <= 0
        # i.e. skip if ANY close_in_months > 0
        if not all(close <= 0 for close in closes_in_months):
            continue

        # 8) Additional filters
        # Original: market_cap > 100 AND (sma_volume_20 * latest_close > 10,000,000)
        if market_cap > 100 and (sma_volume_20 * latest_close > 1e7):
            data_dict = {
                'id': stock_id,
                'symbol': earliest_row['symbol'],  # or latest_row['symbol']
                'latest_price': float(latest_close),
                'change': float(latest_close - earliest_close),
                'calculated_pct_change': float(pct_change),
                'sma_volume_20': float(sma_volume_20),
                'price_rating': None,  # placeholder,
                'market_cap': market_cap,
                'timestamp': latest_row['datetime'].isoformat(),
            }
            response_data.append(data_dict)

    # Sort final results by 'calculated_pct_change' descending
    response_data.sort(key=lambda x: x['calculated_pct_change'], reverse=True)

    return response_data


def get_filtered_data_for_big_players():
    from datetime import datetime, timedelta

    response_data = []
    end_date = datetime.now()
    start_date = end_date - timedelta(days=5 * 365)

    historical_qs = HistoricalData.objects.filter(
        period='5y',
        interval='1d',
        datetime__range=[start_date, end_date]
    ).select_related('stock')

    if not historical_qs.exists():
        return response_data

    records = [{
        'stock_id': r.stock_id,
        'symbol': r.stock.ticker,
        'datetime': r.datetime,
        'close_price': r.close_price,
        'volume': r.volume,
    } for r in historical_qs.iterator()]

    df = pd.DataFrame(records)
    if df.empty:
        return response_data

    df.sort_values('datetime', inplace=True)
    df.set_index('datetime', inplace=True)

    for stock_id, grp in df.groupby('stock_id'):
        grp = grp.sort_index()
        if len(grp) < 30:
            continue

        weekly_df = grp.resample('W-FRI').agg({'close_price': 'last', 'volume': 'sum'}).dropna(subset=['close_price'])
        if len(weekly_df) < 20:
            continue

        latest_weekly_volume = weekly_df.iloc[-1]['volume']
        weekly_df['sma_20_vol'] = weekly_df['volume'].rolling(20).mean()
        last_sma_20_vol = weekly_df.iloc[-1]['sma_20_vol']
        if pd.isna(last_sma_20_vol) or latest_weekly_volume <= 3 * last_sma_20_vol:
            continue

        latest_weekly_date = weekly_df.index[-1]
        daily_upto_week = grp.loc[grp.index <= latest_weekly_date]
        pos = len(daily_upto_week) - 1
        if pos < 30:
            continue

        latest_close = daily_upto_week.iloc[pos]['close_price']
        close_30 = daily_upto_week.iloc[pos - 30]['close_price']
        if close_30 <= 0:
            continue

        perf_change = latest_close - close_30
        perf_pct = (perf_change / close_30) * 100

        if pos < 1:
            continue
        close_1d = daily_upto_week.iloc[pos - 1]['close_price']
        if close_1d <= 0:
            continue

        change_1d = latest_close - close_1d
        pct_1d = (change_1d / close_1d) * 100

        price_rating = CalculatedMetrics.objects.filter(stock__ticker=daily_upto_week.iloc[pos]['symbol'],
                                                        key='price_rating').values_list('value', flat=True).first()
        earning_rating = CalculatedMetrics.objects.filter(stock__ticker=daily_upto_week.iloc[pos]['symbol'],
                                                          key='earning_rating').values_list('value', flat=True).first()
        investo_rating = CalculatedMetrics.objects.filter(stock__ticker=daily_upto_week.iloc[pos]['symbol'],
                                                          key='investo_rating').values_list('value', flat=True).first()

        response_data.append({
            'id': stock_id,
            'symbol': daily_upto_week.iloc[pos]['symbol'],
            'latest_price': float(latest_close),
            'performance_change': float(perf_change),
            'performance_pct_change': float(perf_pct),
            'change_1d': float(change_1d),
            'pct_change_1d': float(pct_1d),
            'price_rating': float(price_rating) if price_rating is not None else None,
            'earning_rating': float(earning_rating) if earning_rating is not None else None,
            'investo_rating': float(investo_rating) if investo_rating is not None else None,
        })

    response_data.sort(key=lambda x: x['performance_pct_change'], reverse=True)
    return response_data


def get_weekly_breakout_data():
    """
    Same screen as before, but now:
      * change / pct_change  -> 1-day move
      * performance_*        -> 30-day move
    """

    start_time = time.time()
    end_date = timezone.now()
    start_date = end_date - timedelta(days=5 * 365)

    daily_qs = HistoricalData.objects.filter(
        period='5y',
        interval='1d',
        datetime__range=[start_date, end_date]
    ).select_related('stock')

    if not daily_qs.exists():
        return "No daily data."

    records = [{
        'stock_id': r.stock_id,
        'ticker': r.stock.ticker,
        'datetime': r.datetime,
        'open': r.open_price,
        'high': r.high_price,
        'low': r.low_price,
        'close': r.close_price,
        'volume': r.volume,
    } for r in daily_qs.iterator()]

    df = pd.DataFrame(records)
    if df.empty:
        return "No data in DataFrame."

    df.sort_values('datetime', inplace=True)
    df.set_index('datetime', inplace=True)

    breakout_entries = []

    for stock_id, grp in df.groupby('stock_id'):
        grp = grp.sort_index()
        if len(grp) < 200:
            continue

        weekly_df = grp.resample('W-FRI').agg({
            'open': 'first',
            'high': 'max',
            'low': 'min',
            'close': 'last',
            'volume': 'sum'
        }).dropna(subset=['close'])

        if len(weekly_df) < 200:
            continue

        weekly_df['sma_20'] = weekly_df['close'].rolling(20).mean()
        weekly_df['sma_30'] = weekly_df['close'].rolling(30).mean()
        weekly_df['sma_50'] = weekly_df['close'].rolling(50).mean()
        weekly_df['sma_200'] = weekly_df['close'].rolling(200).mean()

        latest_w = weekly_df.iloc[-1]
        prev_w = weekly_df.iloc[-2]

        if pd.isna(latest_w[['sma_20', 'sma_30', 'sma_50', 'sma_200']]).any():
            continue

        conds = [
            latest_w['close'] > latest_w['sma_20'],
            latest_w['close'] > latest_w['sma_30'],
            latest_w['sma_50'] > latest_w['sma_200'],
            (latest_w['high'] - latest_w['low']) < (prev_w['high'] - prev_w['low']),
        ]

        stock_obj = Stock.objects.filter(id=stock_id).first()
        if not stock_obj:
            continue
        mc_record = StockFundamentalsData.objects.filter(
            stock=stock_obj, metric_name="market_cap"
        ).first()
        market_cap = mc_record.value if mc_record and mc_record.value else 0
        conds.append(market_cap >= 1000)

        if not all(conds):
            continue

        latest_week_end = weekly_df.index[-1]
        daily_grp = grp.loc[grp.index <= latest_week_end]
        pos = len(daily_grp) - 1
        if pos < 30:
            continue

        latest_close = daily_grp.iloc[pos]['close']
        close_1d = daily_grp.iloc[pos - 1]['close']
        close_30 = daily_grp.iloc[pos - 30]['close']
        if close_1d <= 0 or close_30 <= 0:
            continue

        change_1d = latest_close - close_1d
        pct_1d = (change_1d / close_1d) * 100

        perf_change = latest_close - close_30
        perf_pct = (perf_change / close_30) * 100

        price_rating = CalculatedMetrics.objects.filter(
            stock__ticker=stock_obj.ticker, key='price_rating'
        ).values_list('value', flat=True).first()
        earning_rating = CalculatedMetrics.objects.filter(
            stock__ticker=stock_obj.ticker, key='earning_rating'
        ).values_list('value', flat=True).first()
        investo_rating = CalculatedMetrics.objects.filter(
            stock__ticker=stock_obj.ticker, key='investo_rating'
        ).values_list('value', flat=True).first()

        def _clean(val):
            if val is None:
                return None
            val = float(val)
            return None if math.isnan(val) else int(val)

        breakout_entries.append(
            BreakoutSoonWeekly(
                symbol=stock_obj.ticker,
                latest_price=latest_close,
                change=change_1d,
                pct_change=pct_1d,
                performance_change=perf_change,
                performance_pct_change=perf_pct,
                market_cap=market_cap,
                price_rating=_clean(price_rating),
                earning_rating=_clean(earning_rating),
                investo_rating=_clean(investo_rating),
            )
        )

    with transaction.atomic():
        BreakoutSoonWeekly.objects.bulk_create(breakout_entries)

    total_time = time.time() - start_time
    return f"Inserted {len(breakout_entries)} rows in {total_time:.2f}s."


def get_ipo_data() -> str:
    """
    Insert IPO-type stocks into IPOData.

    ▸ 5-year daily history is pulled from HistoricalData.
    ▸ Filter rules (per stock):
        • latest daily volume  > 5 000
        • market-cap test can be re-enabled if needed
        • **fails** the “twelve-months-ago close > 0” check
    ▸ Calculates
        • one-day change / %-change      →  change  &  pct_change
        • 30-day change / %-change       →  performance_change  &  performance_pct_change
    """

    start_time = time.time()

    end_dt = timezone.now()
    start_dt = end_dt - timedelta(days=5 * 365)  # ≈ 5 years

    daily_qs = (
        HistoricalData.objects
        .filter(period='5y', interval='1d', datetime__range=[start_dt, end_dt])
        .select_related('stock')
        .order_by('datetime')
    )

    if not daily_qs.exists():
        return "No daily records found."

    rows = [
        {
            'stock_id': row.stock_id,
            'ticker': row.stock.ticker,
            'datetime': row.datetime,
            'close': row.close_price,
            'volume': row.volume,
        }
        for row in daily_qs.iterator()
    ]

    df = pd.DataFrame(rows)
    if df.empty:
        return "No valid rows."

    df.sort_values('datetime', inplace=True)
    df.set_index('datetime', inplace=True)

    grouped = df.groupby('stock_id')
    date_12m_ago = end_dt - timedelta(days=365)
    ipo_entries: list[IPOData] = []

    for stock_id, grp in grouped:
        grp = grp.sort_index()
        if grp.empty:
            continue

        stock_obj = Stock.objects.filter(id=stock_id).first()
        if not stock_obj:
            continue

        # Market-cap
        mcap_rec = StockFundamentalsData.objects.filter(
            stock=stock_obj, metric_name='market_cap'
        ).first()
        market_cap = mcap_rec.value if mcap_rec else 0

        # Latest daily volume  > 5 000
        latest_row = grp.iloc[-1]
        latest_volume = latest_row['volume']
        if latest_volume <= 5_000:
            continue

        # Fail the “12-months-ago close > 0” test
        grp_12m = grp.loc[grp.index <= date_12m_ago]
        if not grp_12m.empty and grp_12m.iloc[-1]['close'] > 0:
            continue

        # Need at least two daily bars for 1-day diff
        if len(grp) < 2:
            continue

        latest_close = latest_row['close']
        prev_close = grp.iloc[-2]['close']
        if prev_close == 0:
            continue

        one_day_change = latest_close - prev_close
        one_day_pct_change = (one_day_change / prev_close) * 100

        if len(grp) >= 31:
            close_30d_ago = grp['close'].iloc[-31]
            perf_change = latest_close - close_30d_ago
            perf_pct_change = (perf_change / close_30d_ago) * 100
        else:
            perf_change = perf_pct_change = None

        def rating(key: str):
            obj = CalculatedMetrics.objects.filter(stock=stock_obj, key=key).first()
            if obj is None:
                return None
            try:
                val = float(obj.value)
                return None if math.isnan(val) else int(val)
            except (ValueError, TypeError):
                return None

        price_rating = rating('price_rating')
        earning_rating = rating('earning_rating')
        investo_rating = rating('investo_rating')

        ipo_entries.append(
            IPOData(
                symbol=stock_obj.ticker,
                latest_price=latest_close,
                change=one_day_change,
                pct_change=one_day_pct_change,
                performance_change=perf_change,
                performance_pct_change=perf_pct_change,
                market_cap=market_cap,
                price_rating=price_rating,
                earning_rating=earning_rating,
                investo_rating=investo_rating,
            )
        )

    with transaction.atomic():
        IPOData.objects.bulk_create(ipo_entries)

    elapsed = time.time() - start_time
    return f"Inserted {len(ipo_entries)} IPOData rows in {elapsed:.2f}s."


def get_breakout_soon_data():
    """
    Daily breakout screen.

      1) Close ≥ 0.75 × 52-week High
      2) Close ≥ 1.5 × 52-week Low
      3) Close > SMA(50)
      4) Close > SMA(200)
      5) SMA(50) > SMA(200)
      6-8) Today’s range < ranges of each of the three prior sessions
      9) Market-cap ≥ 1000

    ─ change / pct_change  ........  1-day move
    ─ performance_*                 30-day move
    """

    print("[INFO] get_breakout_soon_data started …")

    end_date = timezone.now()
    start_date = end_date - timedelta(days=2 * 365)  # ≈ 2 y

    qs = HistoricalData.objects.filter(
        period='5y',
        interval='1d',
        datetime__range=[start_date, end_date]
    ).select_related('stock')

    if not qs.exists():
        return "No daily data."

    recs = [{
        'stock_id': r.stock_id,
        'ticker': r.stock.ticker,
        'datetime': r.datetime,
        'open': r.open_price,
        'high': r.high_price,
        'low': r.low_price,
        'close': r.close_price,
        'volume': r.volume,
    } for r in qs.iterator()]

    df = pd.DataFrame(recs)
    if df.empty:
        return "No data frame."

    df.sort_values('datetime', inplace=True)
    df.set_index('datetime', inplace=True)

    rows = []

    for stock_id, g in df.groupby('stock_id'):
        g = g.sort_index()
        if len(g) < 200:
            continue

        g['sma_50'] = g['close'].rolling(50).mean()
        g['sma_200'] = g['close'].rolling(200).mean()

        bar = g.iloc[-1]
        close = bar['close']
        high = bar['high']
        low = bar['low']
        sma50 = bar['sma_50']
        sma200 = bar['sma_200']

        if pd.isna(sma50) or pd.isna(sma200) or len(g) < 4:
            continue

        p1, p2, p3 = g.iloc[-2], g.iloc[-3], g.iloc[-4]

        one_year = g.loc[g.index >= (g.index[-1] - pd.Timedelta(days=365))]
        if one_year.empty:
            continue
        high52 = one_year['high'].max()
        low52 = one_year['low'].min()

        conds = [
            close >= 0.75 * high52,
            close >= 1.5 * low52,
            close > sma50,
            close > sma200,
            sma50 > sma200,
            (high - low) < (p1['high'] - p1['low']),
            (high - low) < (p2['high'] - p2['low']),
            (high - low) < (p3['high'] - p3['low']),
        ]

        stock = Stock.objects.filter(id=stock_id).first()
        if not stock:
            continue
        mc_val = StockFundamentalsData.objects.filter(
            stock=stock, metric_name="market_cap"
        ).values_list('value', flat=True).first() or 0
        conds.append(mc_val >= 1000)

        if not all(conds) or len(g) < 31:
            continue

        close_1d = g.iloc[-2]['close']
        close_30d = g.iloc[-31]['close']
        if close_1d <= 0 or close_30d <= 0:
            continue

        change_1d = close - close_1d
        pct_1d = (change_1d / close_1d) * 100
        perf_chg = close - close_30d
        perf_pct = (perf_chg / close_30d) * 100

        pr = CalculatedMetrics.objects.filter(
            stock__ticker=stock.ticker, key='price_rating'
        ).values_list('value', flat=True).first()
        er = CalculatedMetrics.objects.filter(
            stock__ticker=stock.ticker, key='earning_rating'
        ).values_list('value', flat=True).first()
        ir = CalculatedMetrics.objects.filter(
            stock__ticker=stock.ticker, key='investo_rating'
        ).values_list('value', flat=True).first()

        def clean(v):
            if v is None:
                return None
            v = float(v)
            return None if math.isnan(v) else int(v)

        rows.append(
            BreakoutSoonData(
                symbol=stock.ticker,
                latest_price=close,
                change=change_1d,
                pct_change=pct_1d,
                performance_change=perf_chg,
                performance_pct_change=perf_pct,
                market_cap=mc_val,
                price_rating=clean(pr),
                earning_rating=clean(er),
                investo_rating=clean(ir),
            )
        )

    with transaction.atomic():
        BreakoutSoonData.objects.bulk_create(rows)

    return f"Inserted {len(rows)} rows."


def get_daily_breakout_data():
    """
    Daily Breakout screener.
      • change / pct_change ........ 1-day move
      • performance_* ............. 30-day move
    """

    print("[INFO] Running get_daily_breakout_data …")

    end_date = timezone.now()
    start_date = end_date - timedelta(days=180)

    qs = HistoricalData.objects.filter(
        interval='1d',
        datetime__range=[start_date, end_date]
    ).select_related('stock')

    if not qs.exists():
        return 0

    recs = [{
        'ticker': r.stock.ticker,
        'datetime': r.datetime,
        'open': r.open_price,
        'high': r.high_price,
        'low': r.low_price,
        'close': r.close_price,
        'volume': r.volume,
    } for r in qs.iterator()]

    df = pd.DataFrame(recs)
    if df.empty:
        return 0

    df.sort_values('datetime', inplace=True)
    df.set_index('datetime', inplace=True)

    out = []

    for ticker, g in df.groupby('ticker'):
        g = g.sort_index()

        weekly = g.resample('W-FRI').agg({
            'open': 'first',
            'high': 'max',
            'low': 'min',
            'close': 'last',
            'volume': 'sum',
        }).dropna(subset=['close'])

        if len(weekly) < 16 or len(g) < 50:
            continue

        cur_w, last_w = weekly.iloc[-1], weekly.iloc[-2]
        prev15 = weekly.iloc[-16:-1]
        if len(prev15) < 15:
            continue

        max15 = prev15['high'].max()
        conds = [
            last_w['low'] < max15,
            cur_w['close'] > max15,
            last_w['high'] < max15,
        ]

        latest = g.iloc[-1]
        prev = g.iloc[-2]
        conds += [
            latest['close'] > 20,
            latest['high'] > max(1000, prev['close']),
            latest['volume'] > (g['volume'].tail(50).mean() * 3),
        ]

        if not all(conds):
            continue

        if len(g) < 31:
            continue

        close_now = latest['close']
        close_1d = prev['close']
        close_30d = g.iloc[-31]['close']
        if close_1d <= 0 or close_30d <= 0:
            continue

        chg_1d = close_now - close_1d
        pct_1d = (chg_1d / close_1d) * 100
        chg_30d = close_now - close_30d
        pct_30d = (chg_30d / close_30d) * 100

        mc_val = StockFundamentalsData.objects.filter(
            stock__ticker=ticker, metric_name='market_cap'
        ).values_list('value', flat=True).first() or 0

        def _metric(key):
            val = CalculatedMetrics.objects.filter(
                stock__ticker=ticker, key=key
            ).values_list('value', flat=True).first()
            if val is None:
                return None
            val = float(val)
            return None if math.isnan(val) else int(val)

        out.append(
            DailyBreakoutData(
                symbol=ticker,
                latest_price=close_now,
                change=chg_1d,
                pct_change=pct_1d,
                performance_change=chg_30d,
                performance_pct_change=pct_30d,
                market_cap=mc_val,
                price_rating=_metric('price_rating'),
                earning_rating=_metric('earning_rating'),
                investo_rating=_metric('investo_rating'),
            )
        )

    with transaction.atomic():
        DailyBreakoutData.objects.bulk_create(out)

    return f"Inserted {len(out)} rows."


def get_market_trend_lt_data(weeks=10, buffer_weeks=4):
    """
    Returns a list of 'weeks' rows like:
      [
        {"date": "06 Feb", "Above20EMA": 651, "Below20EMA": 1754},
        ...
      ]
    where each 'date' is a *Monday* label for the weekly bar,
    'Above20EMA' is the number of stocks whose weekly Close >= its 30-week EMA,
    'Below20EMA' is the remainder (weekly Close < 30-week EMA).

    :param weeks: how many distinct Mondays to include in the final output
    :param buffer_weeks: extra buffer weeks to fetch daily data for safety
    :return: a list of dicts with "date", "Above20EMA", "Below20EMA"
    """

    today = timezone.now().date()
    shift = today.weekday()
    if shift == 0:
        shift = 7
    last_monday = today - timedelta(days=shift)

    total_weeks_needed = weeks + 30 + buffer_weeks
    days_needed = total_weeks_needed * 7

    end_date = timezone.now()
    start_date = end_date - timedelta(days=days_needed)

    daily_qs = HistoricalData.objects.filter(
        interval='1d',
        datetime__range=[start_date, end_date]
    ).select_related('stock')

    if not daily_qs.exists():
        return []

    records = []
    for row in daily_qs.iterator():
        records.append({
            'stock_id': row.stock_id,
            'symbol': row.stock.ticker,
            'datetime': row.datetime,
            'close': row.close_price,
        })

    df = pd.DataFrame(records)
    if df.empty:
        return []

    df.sort_values('datetime', inplace=True)
    df.set_index('datetime', inplace=True)

    weekly_list = []
    for stock_id, grp in df.groupby('stock_id'):
        grp = grp.sort_index()

        weekly_df = grp.resample('W-MON').agg({'close': 'last'}).dropna()
        if len(weekly_df) < 30:
            continue

        weekly_df['ema_30'] = weekly_df['close'].ewm(span=30, adjust=False).mean()

        for idx, row2 in weekly_df.iterrows():
            if pd.isna(row2['ema_30']):
                continue
            above_ema = row2['close'] >= row2['ema_30']
            weekly_list.append({
                'monday_date': idx.date(),
                'symbol': grp['symbol'].iloc[0],
                'above_ema': above_ema,
            })

    if not weekly_list:
        return []

    df_weekly = pd.DataFrame(weekly_list)

    df_weekly = df_weekly.loc[df_weekly['monday_date'] <= last_monday]
    if df_weekly.empty:
        return []

    grouped_dates = df_weekly.groupby('monday_date')
    results_dict = {}
    for date_val, group in grouped_dates:
        above_count = group['above_ema'].sum()
        total = len(group)
        below_count = total - above_count
        results_dict[date_val] = {
            'Above20EMA': int(above_count),
            'Below20EMA': int(below_count),
        }

    sorted_dates_desc = sorted(results_dict.keys(), reverse=True)
    top_dates = sorted_dates_desc[:weeks]
    top_dates = sorted(top_dates)

    final_results = []
    for d in top_dates:
        date_str = d.strftime("%d %b %y")
        final_results.append({
            "date": date_str,
            "Above20EMA": results_dict[d]['Above20EMA'],
            "Below20EMA": results_dict[d]['Below20EMA'],
        })

    return final_results


def sync_market_trend_weekly(weeks=50):
    """
    Fetch 'weeks' of market trend data (default=50),
    then upsert them into MarketTrendWeekly without creating duplicates.

    This function can be run monthly (or any schedule) from a Lambda or cron job.
    """
    results = get_market_trend_lt_data(weeks=weeks)
    if not results:
        print("No market trend data returned. Nothing to sync.")
        return

    with transaction.atomic():
        for row in results:
            # 'row' is something like:
            # {
            #   "date": "07 Feb 25",
            #   "Above20EMA": 651,
            #   "Below20EMA": 1754
            # }
            date_str = row["date"]  # e.g. "07 Feb 25"
            above = row["Above20EMA"]
            below = row["Below20EMA"]

            monday_date = timezone.datetime.strptime(date_str, "%d %b %y").date()

            obj, created = MarketTrendWeekly.objects.update_or_create(
                monday_date=monday_date,
                defaults={
                    "above_ema": above,
                    "below_ema": below,
                    "sync_date": timezone.now()
                }
            )
            if created:
                print(f"[sync] Created new row for {monday_date}: above={above}, below={below}")
            else:
                print(f"[sync] Updated row for {monday_date}: above={above}, below={below}")

    return "Market Trend Data Successfully synced."


def get_market_trend_data(days=50, buffer_days=10):
    # 1) Figure out how many total days of data we need
    total_needed = days + 20 + buffer_days

    # 2) Identify the last completed day
    #    Option 1: Use 'today' minus 1 day as the last day (assuming no weekend/hholiday logic).
    #    Option 2: Or find the max date in HistoricalData. We'll do the latter.

    # This finds the max date in the DB with interval='1d'
    max_dt = HistoricalData.objects.filter(interval='1d').aggregate(m=Max('datetime'))['m']
    if not max_dt:
        # no data
        return []

    # The last completed date (just date portion)
    last_date = max_dt.date()

    # We'll fetch data from (last_date - total_needed days) up to last_date
    # ignoring time-of-day, so let's do a date range
    end_datetime = timezone.make_aware(datetime.combine(last_date, dtime.time(23, 59, 59)))
    start_datetime = end_datetime - timedelta(days=total_needed)

    # 3) Query daily data
    daily_qs = HistoricalData.objects.filter(
        interval='1d',
        datetime__range=[start_datetime, end_datetime]
    ).select_related('stock')

    if not daily_qs.exists():
        return []

    # Convert to DataFrame
    records = []
    for row in daily_qs.iterator():
        # We only want the date portion
        row_date = row.datetime.date()
        records.append({
            'stock_id': row.stock_id,
            'symbol': row.stock.ticker,
            'date': row_date,
            'close': row.close_price,
        })

    df = pd.DataFrame(records)
    if df.empty:
        return []

    # Sort by date ascending
    df.sort_values('date', inplace=True)

    # 4) Group by stock, compute 20-day EMA
    daily_list = []
    for stock_id, grp in df.groupby('stock_id'):
        grp = grp.sort_values('date')
        # We'll set the index to date for convenience
        grp.set_index('date', inplace=True)

        # Compute 20-day EMA
        # span=20 => alpha=2/(20+1).
        grp['ema_20'] = grp['close'].ewm(span=20, adjust=False).mean()

        # Build rows for each date
        for idx, row2 in grp.iterrows():
            if pd.isna(row2['ema_20']):
                continue  # skip early rows that don't have 20-day EMA yet
            is_above = (row2['close'] >= row2['ema_20'])
            daily_list.append({
                'date': idx,  # a python date
                'symbol': row2['symbol'],
                'above_ema': is_above
            })

    if not daily_list:
        return []

    df_daily = pd.DataFrame(daily_list)
    # 5) Filter only up to the last_date
    df_daily = df_daily[df_daily['date'] <= last_date]
    if df_daily.empty:
        return []

    # Group by date => sum how many are above
    grouped = df_daily.groupby('date')
    results_map = {}
    for dt, group in grouped:
        above_count = group['above_ema'].sum()  # True counts as 1
        total = len(group)
        below_count = total - above_count
        results_map[dt] = {
            'Above20EMA': int(above_count),
            'Below20EMA': int(below_count),
        }

    # 6) Sort the dates descending, take the last `days`, then re-sort ascending
    all_dates = sorted(results_map.keys())
    # We only want the last `days` from that list
    if len(all_dates) > days:
        final_dates = all_dates[-days:]
    else:
        final_dates = all_dates

    # Build final list ascending
    final_list = []
    for d in final_dates:
        final_list.append({
            "date": d.isoformat(),  # or str(d)
            "Above20EMA": results_map[d]['Above20EMA'],
            "Below20EMA": results_map[d]['Below20EMA'],
        })

    return final_list


def sync_market_trend_daily(days=50):
    results = get_market_trend_data(days=days)
    if not results:
        print("No daily market trend data found. Nothing to sync.")
        return

    with transaction.atomic():
        for row in results:
            # row = {"date": "2025-02-10", "Above20EMA": X, "Below20EMA": Y}
            date_str = row['date']  # e.g. "2025-02-10"
            above = row['Above20EMA']
            below = row['Below20EMA']

            # Convert string -> python date
            daily_date = datetime.strptime(date_str, "%Y-%m-%d").date()

            # Upsert
            obj, created = MarketTrendDaily.objects.update_or_create(
                date=daily_date,
                defaults={
                    'above_ema': above,
                    'below_ema': below,
                    'sync_date': timezone.now()
                }
            )
            if created:
                print(f"[sync_daily] Created new row for {daily_date}: above={above}, below={below}")
            else:
                print(f"[sync_daily] Updated row for {daily_date}: above={above}, below={below}")


#######################################################################################################

# Reversal Data Sync

def compute_rsi(series, period=14):
    """
    Compute RSI for the given price 'series' (pandas Series), over 'period' bars.
    A simple pure-pandas approach:
    """
    delta = series.diff()
    gain = delta.where(delta > 0, 0.0)
    loss = -delta.where(delta < 0, 0.0)

    # Exponential moving average or Wilder's smoothing
    avg_gain = gain.ewm(alpha=1 / period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, adjust=False).mean()

    rs = avg_gain / avg_loss
    rsi = 100 - (100 / (1 + rs))
    return rsi


def sync_reversal_screener_data() -> str | None:
    start_time = time.time()

    stocks = Stock.objects.all()
    if not stocks:
        print("No stocks found.")
        return

    results: list[ReversalData] = []
    days_of_history = 365  # ~1 year of daily bars for RSI

    for stk in stocks:

        # ── 1) pull daily data ────────────────────────────────────────────────
        end_dt   = timezone.now()
        start_dt = end_dt - timedelta(days=days_of_history)

        daily_qs = (
            HistoricalData.objects
            .filter(
                stock=stk,
                interval='1d',
                datetime__range=[start_dt, end_dt]
            )
            .order_by('datetime')
        )
        if daily_qs.count() < 20:
            continue

        rows = [
            {'date': row.datetime.date(), 'close': row.close_price}
            for row in daily_qs.iterator()
        ]
        df = pd.DataFrame(rows)
        if df.empty:
            continue

        df.set_index('date', inplace=True)
        df.index = pd.to_datetime(df.index)          # DatetimeIndex
        df.sort_index(inplace=True)

        # ── 2) weekly RSI(14) ────────────────────────────────────────────────
        weekly = df.resample('W-FRI').agg({'close': 'last'}).dropna()
        if len(weekly) < 14:
            continue

        weekly['rsi'] = compute_rsi(weekly['close'], period=14)
        latest_rsi = weekly['rsi'].iloc[-1]
        if pd.isna(latest_rsi) or latest_rsi <= 60:
            continue

        # ── 3) market-cap filter ─────────────────────────────────────────────
        cap_obj = StockFundamentalsData.objects.filter(
            stock=stk, metric_name='market_cap'
        ).first()
        mcap = int(cap_obj.value) if cap_obj and cap_obj.value else 0
        if mcap < 1_000:
            continue

        # ── 4) latest, 1-day, 5-day, 30-day closes ──────────────────────────
        if len(df) < 2:
            continue

        latest_close      = df['close'].iloc[-1]
        close_1d_ago      = df['close'].iloc[-2]
        change_1d         = latest_close - close_1d_ago
        pct_change_1d     = (change_1d / close_1d_ago) * 100 if close_1d_ago else 0

        # 5-day
        if len(df) >= 6:
            close_5d_ago      = df['close'].iloc[-6]
            change_5d         = latest_close - close_5d_ago
            pct_change_5d     = (change_5d / close_5d_ago) * 100 if close_5d_ago else 0
        else:
            change_5d = pct_change_5d = None

        # 30-day
        if len(df) >= 31:
            close_30d_ago     = df['close'].iloc[-31]
            perf_change_30d   = latest_close - close_30d_ago
            perf_pct_change_30d = (perf_change_30d / close_30d_ago) * 100 if close_30d_ago else 0
        else:
            perf_change_30d = perf_pct_change_30d = None

        # ── 5) ratings ───────────────────────────────────────────────────────
        def rating(key: str):
            cm = CalculatedMetrics.objects.filter(stock=stk, key=key).first()
            if cm is None:
                return None
            try:
                val = float(cm.value)
                return None if math.isnan(val) else int(val)
            except (TypeError, ValueError):
                return None

        price_rating   = rating('price_rating')
        earning_rating = rating('earning_rating')
        investo_rating = rating('investo_rating')

        # ── 6) build model instance ──────────────────────────────────────────
        results.append(
            ReversalData(
                symbol                     = stk.ticker,
                weekly_rsi_14              = latest_rsi,
                latest_price               = latest_close,

                # 1-day
                change                     = change_1d,
                pct_change                 = pct_change_1d,

                # 5-day
                five_day_change            = change_5d,
                five_day_pct_change        = pct_change_5d,

                # 30-day
                performance_change         = perf_change_30d,
                performance_pct_change     = perf_pct_change_30d,

                market_cap                 = mcap,
                price_rating               = price_rating,
                earning_rating             = earning_rating,
                investo_rating             = investo_rating,
            )
        )

    # ── 7) bulk-insert ────────────────────────────────────────────────────────
    with transaction.atomic():
        ReversalData.objects.bulk_create(results)

    print(
        f"Reversal screener done — inserted {len(results)} rows in {time.time() - start_time:.2f}s.")
    return f"Reversal screener done — inserted {len(results)} rows in {time.time() - start_time:.2f}s."


#######################################################################################################

# 30 Day Sector Screener


def sync_30_day_sector_data():
    """
    Fetch ~3 months of daily data for each symbol in 'index_yfinance_symbols',
    compute 30-day difference and store (change, pct_change) in ThirtyDaySectorData.
    Ensures 'Close' is a single column of float data, avoiding multi-column or
    Series-based confusion.
    """

    results_to_create = []

    for index_name, yf_symbol in index_yfinance_symbols.items():
        print(f"Fetching data for {index_name} => {yf_symbol} with period='3mo'")

        try:
            df = yf.download(yf_symbol, period='3mo', progress=False, auto_adjust=False)
        except Exception as e:
            print(f"Error fetching data for {index_name} ({yf_symbol}): {e}")
            continue

        # Ensure the download returned the 'Close' column
        if 'Close' not in df.columns:
            print(f"No 'Close' column for {index_name}, skipping.")
            continue

        # Keep ONLY the 'Close' column and sort ascending by date index
        df = df[['Close']].sort_index()

        if df.empty or len(df) < 31:
            print(f"Not enough rows (<31) for {index_name}, skipping.")
            continue

        # Extract last row's close => float
        latest_close = df['Close'].iloc[-1]
        latest_date = df.index[-1].date()  # date for that last row

        # Extract 30 rows earlier => float
        close_30_days_ago = df['Close'].iloc[-31]

        # If it's still a 1-element Series, convert it to float
        if not np.isscalar(close_30_days_ago):
            close_30_days_ago = close_30_days_ago.item()

        # Check for zero or NaN
        if close_30_days_ago == 0 or np.isnan(close_30_days_ago):
            print(f"{index_name} => invalid 30-days-ago close, skipping.")
            continue

        # Convert them to normal Python floats
        latest_close = float(latest_close)
        close_30_days_ago = float(close_30_days_ago)

        # Calculate the numeric differences
        change_val = latest_close - close_30_days_ago
        pct_val = (change_val / close_30_days_ago) * 100

        # Convert to Decimals if your model fields are DecimalFields
        # (You can let Django auto-convert floats to Decimal, but it's safer/cleaner to do it explicitly.)
        from decimal import Decimal
        change_dec = Decimal(str(change_val))
        pct_dec = Decimal(str(pct_val))

        obj = ThirtyDaySectorData(
            date=latest_date,
            index_name=index_name,
            change=change_dec,
            pct_change=pct_dec,
        )
        results_to_create.append(obj)

    if not results_to_create:
        print("No new 30-day sector data to insert.")
        return

    # Insert, respecting unique_together on (date, index_name)
    with transaction.atomic():
        created_count = 0
        for row in results_to_create:
            try:
                row.save()
                created_count += 1
            except IntegrityError:
                print(f"Duplicate entry for {row.index_name} on {row.date}, skipping.")

    print(f"Inserted {created_count} new rows into ThirtyDaySectorData.")
