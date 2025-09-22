import concurrent.futures
import datetime
import time

import numpy as np
import requests
from asgiref.sync import sync_to_async
# from django.core.cache import cache
from service.models import Stock, HistoricalData, CalculatedMetrics
import pandas as pd
from io import StringIO
import yfinance as yf
from SmartApi import SmartConnect
from service.constants import API_KEY
import yfinance.shared as shared
from datetime import timedelta
from django.utils import timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# Create an object of SmartConnect
obj = SmartConnect(api_key=API_KEY)


# def get_market_cap(stock_symbol):
#     print(f"stock_symbol: {stock_symbol}")
#     try:
#         stock = yf.Ticker(stock_symbol)
#         info = stock.info
#
#         market_cap = info.get('marketCap', None)
#
#         if market_cap:
#             return market_cap
#         else:
#             print(f"Market capitalization information is not available for {stock_symbol}.")
#             return None
#     except Exception as e:
#         return f"An error occurred: {e}"


def get_nifty_50_stocks():
    url_nifty = "https://archives.nseindia.com/content/indices/ind_nifty50list.csv"
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.36'
    }
    response_nifty = requests.get(url_nifty, headers=headers)
    response_nifty.raise_for_status()
    nifty_50_data = StringIO(response_nifty.text)
    df_nifty = pd.read_csv(nifty_50_data)

    url_tokens = 'https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json'
    response_tokens = requests.get(url_tokens)
    token_data = response_tokens.json()
    df_tokens = pd.DataFrame(token_data)

    nifty_50_symbols = df_nifty['Symbol'].tolist()
    df_filtered = df_tokens[(df_tokens['exch_seg'] == 'NSE') & (df_tokens['symbol'].str.contains('-EQ'))]
    df_nifty_50 = df_filtered[df_filtered['symbol'].str.replace('-EQ', '').isin(nifty_50_symbols)]

    return df_nifty_50[['symbol', 'token', 'name']]


@sync_to_async
def get_nse_stocks():

    stocks = Stock.objects.filter(exchange='NSE')

    df_nse = pd.DataFrame(list(stocks.values('symbol', 'token')))

    return df_nse


def get_index_info():
    index_data = {
        '99926000': {'symbol': 'Nifty 50', 'name': 'NIFTY'},
        '99926009': {'symbol': 'Nifty Bank', 'name': 'BANKNIFTY'},
        '99926011': {'symbol': 'NIFTY MIDCAP 100', 'name': 'NIFTY MIDCAP'},
        '99919000': {'symbol': 'Sensex', 'name': 'SENSEX'}
    }
    return index_data


def get_nifty_200_stocks():
    url_nifty = "https://archives.nseindia.com/content/indices/ind_nifty200list.csv"
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.36'
    }
    response_nifty = requests.get(url_nifty, headers=headers)
    response_nifty.raise_for_status()
    nifty_200_data = StringIO(response_nifty.text)
    df_nifty = pd.read_csv(nifty_200_data)

    return df_nifty


def calculate_magic_number_for_tickers(nifty_200):
    nifty200_symbols = nifty_200['Symbol'].tolist()
    nifty200_tickers = [symbol + ".NS" for symbol in nifty200_symbols]

    hist = yf.download(nifty200_tickers, period="1mo", group_by='ticker')

    stock_data_list = []

    for ticker in nifty200_tickers:
        if ticker not in hist.columns or len(hist[ticker]['Volume']) < 21:
            print(f"Not enough data for {ticker}. Skipping...")
            continue

        ticker_data = hist[ticker]

        today_data = ticker_data.iloc[-1]

        open_price = today_data['Open']
        high_price = today_data['High']
        low_price = today_data['Low']
        close_price = today_data['Close']
        current_volume = today_data['Volume']

        volume_avg_20 = ticker_data['Volume'].iloc[-21:-1].mean()

        sma_20 = ticker_data['Close'].iloc[-21:-1].mean()

        prev_close = ticker_data['Close'].iloc[-2]  # The close of the previous day
        price_change_percent = ((close_price - prev_close) / prev_close) * 100

        # Calculate the magic number
        magic_number = (current_volume / volume_avg_20) * price_change_percent if volume_avg_20 != 0 else None

        # Append data for the ticker
        stock_data_list.append({
            "ticker": ticker,
            "open_price": open_price,
            "high_price": high_price,
            "low_price": low_price,
            "close_price": close_price,
            "current_volume": current_volume,
            "20_day_volume_avg": volume_avg_20,
            "20_day_sma": sma_20,
            "price_change_percent": price_change_percent,
            "magic_number": magic_number
        })

    sorted_data = sorted(stock_data_list, key=lambda x: x['magic_number'] if x['magic_number'] is not None else -float('inf'), reverse=True)
    top_gainers = sorted_data[:10]
    top_losers = sorted_data[-10:]

    return {
        "top_gainers": top_gainers,
        "top_losers": top_losers
    }


def historical_data(exchange, token, from_date, to_date, timeperiod):
    try:
        # Get the Stock instance
        stock = Stock.objects.get(exchange=exchange, token=token)

        # Convert date strings to datetime objects
        from_datetime = datetime.datetime.strptime(from_date, '%Y-%m-%d %H:%M')
        to_datetime = datetime.datetime.strptime(to_date, '%Y-%m-%d %H:%M')

        # Fetch historical data within the date range
        historical_data_qs = HistoricalData.objects.filter(
            stock=stock,
            datetime__range=(from_datetime, to_datetime)
        )

        if not historical_data_qs.exists():
            print(f"No historical data available for {stock.symbol} in the given date range.")
            return None

        # Convert QuerySet to DataFrame
        df = pd.DataFrame.from_records(historical_data_qs.values())
        df['DateTime'] = pd.to_datetime(df['datetime'])
        df.set_index('DateTime', inplace=True)
        df.sort_index(inplace=True)

        # Rename columns to match expected format
        df.rename(columns={
            'open_price': 'Open',
            'high_price': 'High',
            'low_price': 'Low',
            'close_price': 'Close',
            'volume': 'Volume'
        }, inplace=True)

        # Select relevant columns
        df = df[['Open', 'High', 'Low', 'Close', 'Volume']]

        return df

    except Stock.DoesNotExist:
        print(f"Stock with exchange {exchange} and token {token} does not exist.")
        return None
    except Exception as e:
        print(f"Failed to fetch historical data for stock {token}: {e}")
        return None


def get_tickers_meeting_criteria(data, stocks, market_cap_map):
    start_time = time.time()
    missed_stocks = []

    if data is None or data.empty:
        print("No historical data available.")
        return {'data': [], 'missed_stocks': missed_stocks, 'total_time': 0}

    stock_data = {
        stock.id: {
            'ticker': stock.ticker,
            'token': stock.token,
            'market_cap': market_cap_map.get(stock.symbol, None),
        }
        for stock in stocks
    }

    stock_ids = list(stock_data.keys())

    # Build DataFrame from data
    df_list = []
    for stock_id, data_item in stock_data.items():
        ticker = data_item['ticker']
        if ticker in data.columns.levels[0]:
            temp_df = data[ticker].copy()
            temp_df.reset_index(inplace=True)
            temp_df['stock_id'] = stock_id
            df_list.append(temp_df)
    if not df_list:
        print("No data available for any tickers.")
        return {'data': [], 'missed_stocks': missed_stocks, 'total_time': time.time() - start_time}

    df = pd.concat(df_list)
    df.rename(columns={'Date': 'datetime'}, inplace=True)
    df.set_index('datetime', inplace=True)

    df.dropna(subset=['Close', 'Volume'], inplace=True)

    stock_counts = df.groupby('stock_id')['Close'].count()
    sufficient_data_stocks = stock_counts[stock_counts >= 1000].index.tolist()

    df = df[df['stock_id'].isin(sufficient_data_stocks)]

    insufficient_stocks = set(stock_ids) - set(sufficient_data_stocks)
    for stock_id in insufficient_stocks:
        symbol = stock_data[stock_id]['ticker']
        missed_stocks.append({'ticker': symbol, 'reason': 'Insufficient data'})

    if df.empty:
        print("No stocks with sufficient data after filtering.")
        total_time = time.time() - start_time
        return {
            'data': [],
            'missed_stocks': missed_stocks,
            'total_time': total_time
        }

    df['Volume_SMA50'] = df.groupby('stock_id')['Volume'].transform(
        lambda x: x.rolling(window=50, min_periods=1).mean())

    weekly_data = df.groupby('stock_id').resample('W').agg({
        'Open': 'first',
        'High': 'max',
        'Low': 'min',
        'Close': 'last',
        'Volume': 'sum'
    }).dropna()

    weekly_data.reset_index(inplace=True)

    ticker_changes = []

    grouped_weekly = weekly_data.groupby('stock_id')
    grouped_daily = df.groupby('stock_id')

    for stock_id, group in grouped_weekly:
        symbol = stock_data[stock_id]['ticker']
        token = stock_data[stock_id]['token']
        market_cap = stock_data[stock_id]['market_cap']

        weekly_prices = group.set_index('datetime').sort_index().last('17W')

        if len(weekly_prices) < 17:
            missed_stocks.append({'ticker': symbol, 'reason': 'Not enough weekly data after filtering'})
            continue

        current_week = weekly_prices.iloc[-1]
        last_week = weekly_prices.iloc[-2]
        prior_weeks = weekly_prices.iloc[:-2]

        max_weekly_high_15_prior = prior_weeks['High'].max()

        rule1 = last_week['Low'] < max_weekly_high_15_prior
        rule4 = last_week['High'] < max_weekly_high_15_prior
        rule2 = current_week['Close'] > max_weekly_high_15_prior

        daily_prices = grouped_daily.get_group(stock_id).sort_index()
        latest_volume = daily_prices['Volume'].iloc[-1]
        latest_volume_sma50 = daily_prices['Volume_SMA50'].iloc[-1]
        latest_close = daily_prices['Close'].iloc[-1]
        latest_high = daily_prices['High'].iloc[-1]

        rule3 = latest_volume > 3 * latest_volume_sma50
        rule5 = latest_close > 20
        max_daily_close_1000_prior = daily_prices['Close'].iloc[-1001:-1].max()
        rule6 = latest_high > max_daily_close_1000_prior

        if all([rule1, rule2, rule3, rule4, rule5, rule6]):
            closed_price = daily_prices['Close'].iloc[-2] if len(daily_prices['Close']) > 1 else daily_prices['Close'].iloc[-1]
            change = latest_close - closed_price
            percent_change = (change / closed_price) * 100 if closed_price != 0 else 0

            ticker_changes.append({
                'symbol': symbol,
                'pct_change': percent_change,
                'change': change,
                'latest_price': latest_close
            })
        else:
            missed_stocks.append({'ticker': symbol, 'reason': 'Did not meet all criteria'})

    if ticker_changes:
        ticker_df = pd.DataFrame(ticker_changes)
        # ticker_df['price_rating'] = ticker_df['pct_change'].rank(method='average', pct=True, ascending=False) * 100
        # ticker_changes = ticker_df.to_dict('records')
    else:
        total_time = time.time() - start_time
        return {
            'data': [],
            'missed_stocks': missed_stocks,
            'total_time': total_time
        }

    total_time = time.time() - start_time

    return {
        'data': ticker_changes,
        'missed_stocks': missed_stocks,
        'total_time': total_time
    }


def get_top_momentum_stocks(days, stocks, market_cap_map):
    """
    Fetch only the necessary daily data from HistoricalData (plus a small buffer)
    to compute momentum (pct_change) over 'days' period.

    1) 'change' and 'pct_change' will now represent the 1-day difference
       (today vs. yesterday).
    2) 'performance_change' and 'performance_pct_change' will be the
       (days)-day difference as originally calculated.
    """

    start_time = time.time()
    missed_stocks = []

    # 1) Date range
    end_date = timezone.now()
    buffer_days = 60
    start_date = end_date - timedelta(days=(days + buffer_days))

    qs = HistoricalData.objects.filter(
        stock__in=stocks,
        interval='1d',
        datetime__range=[start_date, end_date]
    ).select_related('stock').order_by('datetime')

    if not qs.exists():
        print("No daily records found in HistoricalData for the limited range.")
        return {
            'data': [],
            'missed_stocks': missed_stocks,
            'total_time': time.time() - start_time
        }

    # 2) Convert QuerySet -> DataFrame
    records = []
    for row in qs.iterator():
        records.append({
            'datetime': row.datetime,
            'ticker': row.stock.ticker,
            'close': row.close_price
        })

    df = pd.DataFrame(records)
    if df.empty:
        print("No valid data in DataFrame.")
        return {
            'data': [],
            'missed_stocks': missed_stocks,
            'total_time': time.time() - start_time
        }

    # 3) Pivot => index=DateTime, columns=Ticker, values=Close
    df.sort_values('datetime', inplace=True)
    pivot_df = df.pivot(index='datetime', columns='ticker', values='close')

    if len(pivot_df) < (days + 1):
        print(f"Not enough data for the specified {days} days within the limited range.")
        return {
            'data': [],
            'missed_stocks': missed_stocks,
            'total_time': time.time() - start_time
        }

    # 4) Build stock map for market cap lookup
    stock_map = {}
    for s in stocks:
        stock_map[s.ticker] = {
            'symbol': s.symbol,
            'ticker': s.ticker,
            'market_cap': market_cap_map.get(s.symbol, None),
        }

    pivot_tickers = set(pivot_df.columns)
    requested_tickers = {s.ticker for s in stocks}

    # 5) Check for missed
    missing_tickers = requested_tickers - pivot_tickers
    for mt in missing_tickers:
        missed_stocks.append({
            'symbol': mt,
            'reason': "Data not available in HistoricalData (limited range)."
        })

    # 6) Identify the "starting prices" (days+1 ago) and "latest closes" (last row)
    starting_prices = pivot_df.iloc[-(days + 1)]
    latest_closes = pivot_df.iloc[-1]

    momentum_data = []
    for ticker in requested_tickers:
        if ticker not in pivot_df.columns:
            continue

        sp = starting_prices.get(ticker, None)  # close from (days+1) ago
        lc = latest_closes.get(ticker, None)    # latest close

        if pd.isna(sp) or pd.isna(lc):
            missed_stocks.append({
                'symbol': ticker,
                'reason': f"Missing data {days} days ago or latest"
            })
            continue

        if sp == 0:
            missed_stocks.append({
                'symbol': ticker,
                'reason': "Starting price is 0"
            })
            continue

        change = lc - sp
        pct_change = (change / sp) * 100  # <-- This is the (days)-day performance

        # --------------- RATINGS LOOKUP ---------------
        price_rating_obj = CalculatedMetrics.objects.filter(
            stock__ticker=ticker,
            key='price_rating'
        ).first()
        price_rating = float(price_rating_obj.value) if price_rating_obj else None

        earning_rating_obj = CalculatedMetrics.objects.filter(
            stock__ticker=ticker,
            key='earning_rating'
        ).first()
        earning_rating = float(earning_rating_obj.value) if earning_rating_obj else None

        investo_rating_obj = CalculatedMetrics.objects.filter(
            stock__ticker=ticker,
            key='investo_rating'
        ).first()
        investo_rating = float(investo_rating_obj.value) if investo_rating_obj else None

        # 1) We'll temporarily call these the 'performance_*' stats
        performance_change = change
        performance_pct_change = pct_change

        # 2) Now let's compute the 1-day change and 1-day pct
        #    We need the last two rows in pivot_df for this ticker
        #    The last row is pivot_df.iloc[-1], the previous row is pivot_df.iloc[-2].
        prev_day_close = pivot_df.iloc[-2].get(ticker, np.nan)
        if pd.isna(prev_day_close) or prev_day_close == 0:
            # If we can't compute 1-day changes, skip or store them as None
            daily_change = None
            daily_pct_change = None
        else:
            daily_change = lc - prev_day_close
            daily_pct_change = (daily_change / prev_day_close) * 100

        # 3) In the final dict:
        #    - 'change' / 'pct_change' => the 1-day stats
        #    - 'performance_change' / 'performance_pct_change' => the (days)-day stats
        momentum_data.append({
            'symbol': ticker,
            'latest_price': lc,
            'change': daily_change,  # 1-day
            'pct_change': daily_pct_change,  # 1-day
            'performance_change': performance_change,  # (days)-day
            'performance_pct_change': performance_pct_change,  # (days)-day
            'market_cap': stock_map[ticker]['market_cap'],
            'price_rating': price_rating,
            'earning_rating': earning_rating,
            'investo_rating': investo_rating
        })

    if not momentum_data:
        print("No momentum data could be calculated.")
        total_time = time.time() - start_time
        return {
            'data': [],
            'missed_stocks': missed_stocks,
            'total_time': total_time
        }

    # 7) Convert to DataFrame to sort by 1-day pct_change descending
    momentum_df = pd.DataFrame(momentum_data)
    # We can drop rows missing 1-day stats if you prefer
    # momentum_df.dropna(subset=['pct_change', 'change'], inplace=True)

    # Sort descending by 1-day pct_change (or keep original logic if you prefer)
    momentum_df.sort_values(by='pct_change', ascending=False, inplace=True, na_position='last')

    total_time = time.time() - start_time
    print(f"Calculated momentum for {len(momentum_df)} tickers in {total_time:.2f} seconds.")

    return {
        'data': momentum_df.to_dict(orient='records'),
        'missed_stocks': missed_stocks,
        'total_time': total_time
    }



def download_stock_data(tickers_list, start_date, end_date):
    try:
        # Split the tickers list into two halves
        mid_index = len(tickers_list) // 2
        tickers_part1 = tickers_list[:mid_index]
        tickers_part2 = tickers_list[mid_index:]

        historical_data_list = []
        failed_ticker = []

 

        # Function to download data for a list of tickers
        def download_batch(tickers):
            data = yf.download(
                tickers=tickers,
                start=start_date,
                end=end_date,
                interval='1d',
                group_by='ticker',
                threads=True,
                progress=False,
            )
            failed_ticker.extend(shared._ERRORS.keys())
            # print(f"History data download Failed for these {len(list(shared._ERRORS.keys()))} tickers: {list(shared._ERRORS.keys())}")
            return data

        # Download first half of the tickers
        data1 = download_batch(tickers_part1)

        if data1 is not None and not data1.empty:
            historical_data_list.append(data1)
        else:
            print("Failed to download historical data for the first batch.")

        # Download second half of the tickers
        data2 = download_batch(tickers_part2)
        if data2 is not None and not data2.empty:
            historical_data_list.append(data2)
        else:
            print("Failed to download historical data for the second batch.")

        # Concatenate data from both batches
        if historical_data_list:
            historical_data = pd.concat(historical_data_list, axis=1)
            print(f"History Data Download failed for these {len(failed_ticker)} tickers: {failed_ticker}")
            return historical_data
        else:
            print("Failed to download any historical data.")
            print(f"History Data Download failed for these {len(failed_ticker)} tickers: {failed_ticker}")
            return None

    except Exception as e:
        print(f"Failed to download historical data: {str(e)}")
        return None


def download_recent_data(tickers_list):
    try:
        # Split the tickers list into two halves
        mid_index = len(tickers_list) // 2
        tickers_part1 = tickers_list[:mid_index]
        tickers_part2 = tickers_list[mid_index:]

        recent_data_list = []

        failed_ticker = []
        def download_batch(tickers):
            data = yf.download(
                tickers=tickers,
                period='5d',
                interval='1m',
                group_by='ticker',
                threads=True,
                progress=False,
            )
            failed_ticker.extend(shared._ERRORS.keys())
            # print(f"Recent data download Failed for these {len(list(shared._ERRORS.keys()))} tickers: {list(shared._ERRORS.keys())}")
            return data

        # Download first half of the tickers
        data1 = download_batch(tickers_part1)
        if data1 is not None and not data1.empty:
            recent_data_list.append(data1)
        else:
            print("Failed to download recent data for the first batch.")

        # Download second half of the tickers
        data2 = download_batch(tickers_part2)
        if data2 is not None and not data2.empty:
            recent_data_list.append(data2)
        else:
            print("Failed to download recent data for the second batch.")

        # Concatenate data from both batches
        if recent_data_list:
            recent_data = pd.concat(recent_data_list, axis=1)
            print(f"Recent Data Download failed for these {len(failed_ticker)} tickers: {failed_ticker}")
            return recent_data
        else:
            print("Failed to download any recent data.")
            print(f"Recent Data Download failed for these {len(failed_ticker)} tickers: {failed_ticker}")
            return None

    except Exception as e:
        print(f"Failed to download recent data: {str(e)}")
        return None


def get_market_cap(tickers_list):
    try:
        all_symbols = " ".join(tickers_list)
        tickers = yf.Tickers(all_symbols)
        ticker_market_caps = {}
        failed_tickers = []
        for ticker in tickers_list:
            try:
                # price = tickers.tickers[ticker].info["currentPrice"]
                market_cap = tickers.tickers[ticker].info["marketCap"]
                ticker_market_caps[ticker] = market_cap
            except Exception as err:
                failed_tickers.append(ticker)
                print(f"Failed to get market cap for {ticker}: {err}")
        if len(failed_tickers) > 0:
            print(f"Failed to download market cap for these {len(failed_tickers)} tickers: {failed_tickers}")

        return ticker_market_caps

    except Exception as err:
        print(f"Error while fetching market cap for set of tickers: {tickers_list}")
        return ticker_market_caps
