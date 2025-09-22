import json
import logging
import math
import os
import re
import time
from concurrent.futures import as_completed, ThreadPoolExecutor
from datetime import timedelta, datetime
from decimal import InvalidOperation, Decimal

import requests
import pandas as pd
from io import StringIO

from dateutil.relativedelta import relativedelta
from django.db.models import Max
from django.utils import timezone
from yfinance.exceptions import YFRateLimitError

from service.common_utils import remove_suffix
from service.constants import equity_stocks_url, equity_stocks_req_headers
from service.models import Stock, HistoricalData, StockFundamentalsData, CalculatedMetrics, QuarterlyFundamentalData, IndexPrice
from django.db import transaction
import yfinance as yf
from yfinance import shared
logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = int(os.getenv("BATCH_SIZE", 250))
DEFAULT_SET_INDEX = int(os.getenv("DEFAULT_SET", 0))

"""
Utils functions to store/update NSE equity stocks list in DB.
"""


def fetch_stocks_data():
    try:
        response = requests.get(equity_stocks_url, headers=equity_stocks_req_headers, timeout=15)
        response.raise_for_status()
        df_nse = pd.read_csv(StringIO(response.text))
    except requests.exceptions.RequestException as e:
        raise Exception(f"Error fetching NSE stocks list data: {e}")

    url_tokens = 'https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json'
    try:
        response_tokens = requests.get(url_tokens)
        response_tokens.raise_for_status()
        token_data = response_tokens.json()
        df_tokens = pd.DataFrame(token_data)
        logger.info(f"Number of tokens in OpenAPIScripMaster.json: {len(df_tokens)}")
    except Exception as e:
        raise Exception(f"Failed to fetch tokens data from {url_tokens}: {e}")

    # Clean tokens DataFrame
    df_tokens[['symbol_base', 'series']] = df_tokens['symbol'].str.rsplit('-', n=1, expand=True)
    df_tokens['series'] = df_tokens['series'].str.strip().str.upper()
    df_tokens['symbol_base'] = df_tokens['symbol_base'].str.strip().str.upper()

    # Clean symbols using remove_suffix
    df_tokens['symbol_base'] = df_tokens['symbol_base'].apply(remove_suffix)
    df_tokens['symbol'] = df_tokens['symbol_base']  # Cleaned symbol

    # Generate cleaned tickers
    df_tokens['ticker'] = df_tokens['symbol'] + ".NS"

    logger.info(f"df_tokens after cleaning:\n{df_tokens[['symbol', 'ticker', 'series']].head()}")

    # Clean NSE DataFrame
    df_nse.rename(columns=lambda x: x.strip(), inplace=True)
    df_nse.rename(columns={'SERIES': 'series'}, inplace=True)
    df_nse['series'] = df_nse['series'].str.strip().str.upper()
    df_nse['SYMBOL'] = df_nse['SYMBOL'].str.strip().str.upper()

    # Clean SYMBOL in NSE data
    df_nse['SYMBOL'] = df_nse['SYMBOL'].apply(remove_suffix)

    logger.info(f"df_nse after cleaning:\n{df_nse[['SYMBOL', 'series']].head()}")

    # Filter tokens for NSE exchange
    df_filtered = df_tokens[df_tokens['exch_seg'] == 'NSE']
    df_filtered = df_filtered.dropna(subset=['symbol_base', 'series'])
    df_nse_clean = df_nse.dropna(subset=['SYMBOL', 'series'])

    # Merge the DataFrames
    merged_df = pd.merge(
        df_filtered,
        df_nse_clean[['SYMBOL', 'series']],
        left_on=['symbol_base', 'series'],
        right_on=['SYMBOL', 'series'],
        how='inner'
    )
    merged_df = merged_df.drop_duplicates(subset='symbol')

    return merged_df[['symbol', 'token', 'ticker']].to_dict('records')


def clean_stock_table():
    try:
        Stock.objects.all().delete()
        logger.info("Cleaned Stock table successfully.")
    except Exception as e:
        logger.error(f"Error cleaning Stock table: {e}")


def bulk_create_stocks(stock_data):
    try:
        if not isinstance(stock_data, list):
            raise ValueError("stock_data must be a list of dictionaries")

        stocks = [
            Stock(
                symbol=entry['symbol'],  # Cleaned symbol
                token=entry['token'],
                exchange=entry.get('exchange', 'NSE'),
                ticker=entry['ticker']  # Cleaned ticker
            )
            for entry in stock_data
        ]
        Stock.objects.bulk_create(stocks)
        logger.info(f"Inserted {len(stocks)} records into Stock table.")
    except Exception as e:
        logger.error(f"Error bulk inserting stocks: {e}")
        raise


"""
Utils functions to store/update Historical data for all the stocks in DB.
"""


def download_stock_data(tickers_list, start_date, end_date):
    try:
        # Split tickers into two halves
        tickers_list = list(set(tickers_list))
        logger.info(f"Starting to download Historical data for {len(tickers_list)} tickers.")
        logger.info("Data will be downloaded in 2 batches with max_retries=4.")

        mid_index = len(tickers_list) // 2
        tickers_part1 = tickers_list[:mid_index]
        tickers_part2 = tickers_list[mid_index:]

        historical_data_list = []
        failed_ticker = []

        def download_batch(tickers):
            data = yf.download(
                start=start_date,
                end=end_date,
                tickers=tickers,
                interval='1d',
                group_by='ticker',
                threads=True,
                progress=False,
            )
            failed_ticker.extend(shared._ERRORS.keys())
            return data

        # Download first half of the tickers
        data1 = download_batch(tickers_part1)
        if data1 is not None and not data1.empty:
            historical_data_list.append(data1)

        # Download second half of the tickers
        data2 = download_batch(tickers_part2)
        if data2 is not None and not data2.empty:
            historical_data_list.append(data2)

        # Retry failed tickers up to 4 times
        max_retries = 4
        for attempt in range(max_retries):
            if failed_ticker:
                logger.info(f"Retrying failed tickers (Attempt {attempt + 1}): {len(failed_ticker)}")
                retry_tickers = failed_ticker.copy()
                failed_ticker.clear()
                retry_data = download_batch(retry_tickers)
                if retry_data is not None and not retry_data.empty:
                    historical_data_list.append(retry_data)
            else:
                break

        # Concatenate data from all successful downloads
        if historical_data_list:
            historical_data = pd.concat(historical_data_list, axis=1)
            logger.error(f"Failed tickers after retries: {failed_ticker}")
            logger.info("Finished downloading historical data.")
            return historical_data
        else:
            logger.error("No historical data downloaded.")
            logger.error(f"Final failed tickers: {failed_ticker}")
            return None

    except Exception as e:
        logger.error(f"Error downloading historical data: {str(e)}")
        return None


def store_historical_data(historical_data):
    """
    Processes a chunk of historical data returned by yfinance,
    reshapes it, and inserts it into the DB using bulk_create.
    """
    try:
        logger.info("Storing Historical Data (chunk) ...")
        start_time = time.time()

        if historical_data is None or historical_data.empty:
            logger.error("No historical data to store for this chunk.")
            return

        # Drop 'Adj Close' if you don't need it
        if 'Adj Close' in historical_data.columns.levels[-1]:
            historical_data.drop(columns='Adj Close', level=1, inplace=True)

        # Ensure the DataFrame has a MultiIndex for columns: (ticker, field)
        if historical_data.columns.nlevels != 2:
            logger.error("Unexpected data format: columns should have two levels (ticker, field).")
            logger.info(f"DataFrame columns: {historical_data.columns}")
            return

        # Check for duplicate tickers in columns
        tickers = historical_data.columns.get_level_values(0)
        duplicate_tickers = tickers[tickers.duplicated()].unique()
        if len(duplicate_tickers) > 0:
            logger.error(f"Duplicate tickers found in columns: {duplicate_tickers}")
            historical_data = historical_data.loc[:, ~historical_data.columns.duplicated()]
            logger.info(f"DataFrame columns after removing duplicates: {historical_data.columns}")

        # 1. Reshape (stack)
        df = historical_data.stack(level=0).reset_index()
        date_column = historical_data.index.name if historical_data.index.name else 'Date'
        df.rename(columns={'level_1': 'Ticker', date_column: 'Date'}, inplace=True)

        # 2. Rename columns for the HistoricalData model
        df.rename(columns={
            'Open': 'open_price',
            'Close': 'close_price',
            'High': 'high_price',
            'Low': 'low_price',
            'Volume': 'volume',
        }, inplace=True)

        # 3. Drop rows missing essential fields
        essential_fields = ['Ticker', 'Date', 'open_price', 'high_price', 'low_price', 'close_price', 'volume']
        initial_count = len(df)
        df.dropna(subset=essential_fields, inplace=True)
        dropped_rows = initial_count - len(df)
        if dropped_rows > 0:
            logger.warning(f"Dropped {dropped_rows} rows due to missing essential data.")

        if df.empty:
            logger.warning("DataFrame is empty after cleaning.")
            return

        # 4. Map Tickers -> Stock objects
        unique_tickers = df['Ticker'].unique().tolist()
        stocks = Stock.objects.filter(ticker__in=unique_tickers)
        stock_map = {stock.ticker: stock for stock in stocks}
        missing_stocks = set(unique_tickers) - set(stock_map.keys())
        if missing_stocks:
            logger.error(f"Missing Stock entries for tickers: {missing_stocks}")

        df['stock'] = df['Ticker'].map(stock_map)
        df = df[df['stock'].notnull()]  # drop rows where no Stock found

        # Convert 'Date' to datetime
        df['datetime'] = pd.to_datetime(df['Date'])

        # 5. Identify existing records to avoid duplication
        df['stock_id'] = df['stock'].apply(lambda x: x.id)
        unique_entries = df[['stock_id', 'datetime']].drop_duplicates()
        existing_entries = HistoricalData.objects.filter(
            stock_id__in=unique_entries['stock_id'],
            datetime__in=unique_entries['datetime']
        ).values_list('stock_id', 'datetime')
        existing_set = set(existing_entries)

        df['tuple'] = list(zip(df['stock_id'], df['datetime']))
        new_df = df[~df['tuple'].isin(existing_set)]

        logger.info(f"New records to insert: {new_df.shape[0]}")

        if new_df.empty:
            logger.info("No new records to insert for this chunk.")
            return

        # 6. Prepare HistoricalData instances
        instances = []
        for _, row in new_df.iterrows():
            instance = HistoricalData(
                stock_id=row['stock_id'],
                datetime=row['datetime'],
                open_price=row['open_price'],
                high_price=row['high_price'],
                low_price=row['low_price'],
                close_price=row['close_price'],
                volume=int(row['volume']),
                period='5y',    # or 'auto'
                interval='1d',  # or anything else
            )
            instances.append(instance)

        # 7. Bulk insert in smaller batches
        if instances:
            with transaction.atomic():
                bulk_create_in_chunks(HistoricalData, instances, chunk_size=1000)
            logger.info(f"Inserted {len(instances)} new records for this chunk.")

        logger.info(f"Time taken for storing chunk: {time.time() - start_time} seconds")

    except pd.errors.InvalidIndexError as e:
        logger.error(f"Pandas InvalidIndexError: {str(e)}")
    except pd.errors.DuplicateLabelError as e:
        logger.error(f"Pandas DuplicateLabelError: {str(e)}")
    except Exception as e:
        logger.error(f"Error storing historical data: {str(e)}")


"""
Utils functions to store/update Fundamental data for all the stocks in DB.
"""


def handle_value(ticker, metric_name, date_val, float_val, logger):
    """
    Convert float_val to a valid Decimal or decide if it should be flagged as is_null or skipped.
    Returns (Decimal_or_None, is_null_bool, skip_bool).

    - If float_val is None => (None, True, False): store a record, is_null=True.
    - If float_val is NaN or Inf => log warning and skip => (None, False, True).
    - Else => store a Decimal => (Decimal, False, False).
    """
    if float_val is None:
        return (None, True, False)

    try:
        if math.isnan(float_val) or math.isinf(float_val):
            logger.warning(
                f"[{ticker}] NaN/Inf for '{metric_name}' on {date_val}. Skipping."
            )
            return (None, False, True)
    except (TypeError, ValueError):
        logger.warning(
            f"[{ticker}] Invalid numeric '{float_val}' for '{metric_name}' on {date_val}. Skipping."
        )
        return (None, False, True)

    # Convert to Decimal
    try:
        return (Decimal(str(float_val)), False, False)
    except (InvalidOperation, ValueError):
        logger.warning(
            f"[{ticker}] Could not convert '{float_val}' to Decimal for '{metric_name}' on {date_val}. Skipping."
        )
        return (None, False, True)


def chunk_list(lst, chunk_size):
    """
    Splits the list 'lst' into consecutive chunks of length 'chunk_size'.
    Example: chunk_list([1,2,3,4,5], 2) -> [[1,2],[3,4],[5]]
    """
    for i in range(0, len(lst), chunk_size):
        yield lst[i:i + chunk_size]


def fetch_chunk(chunk_tickers):
    """
    Fetch a chunk of tickers from yfinance in a loop with exponential backoff
    whenever we hit a rate limit.

    Returns a dict {ticker: yfinance.Ticker object or None} for each ticker in 'chunk_tickers'.
    """
    results = {}
    backoff = 5
    chunk_str = " ".join(chunk_tickers)

    while True:
        try:
            tickers_data = yf.Tickers(chunk_str)
            # Successfully fetched, map each ticker to its Ticker object
            for t in chunk_tickers:
                results[t] = tickers_data.tickers.get(t)
            break
        except YFRateLimitError:
            logger.warning(f"[fetch_chunk] Rate limit. Sleeping {backoff}s, then retry.")
            time.sleep(40)
            backoff = min(backoff * 2, 300)  # up to 5 minutes
        except Exception as e:
            logger.error(f"[fetch_chunk] Error fetching chunk: {e}")
            # If there's a general error, we can skip or break. Let's skip returning data for these.
            for t in chunk_tickers:
                results[t] = None
            break

    return results


def update_stock_market_cap(batch_size=DEFAULT_BATCH_SIZE,
                            set_index=DEFAULT_SET_INDEX):
    """
    Fetch market-cap for only <batch_size> stocks.
    The *set_index* decides which slice of the master list to use:
        set_index = 0  -> first  0-299
        set_index = 1  -> next 300-599
        ...
    Pass both values from the Lambda *event* or env-vars.
    """
    start_time = time.time()
    logger.info(
        f"Starting update_stock_market_cap_single_thread "
        f"(set={set_index}, batch_size={batch_size})"
    )

    try:
        # 1. pull just the slice we want
        offset = set_index * batch_size
        stock_qs = (
            Stock.objects
                 .all()
                 .order_by('id')
                 [offset : offset + batch_size]
                 .values('id', 'ticker')
        )

        if not stock_qs:
            logger.warning("No stocks found for this batch.")
            return

        ticker_to_id = {row['ticker']: row['id'] for row in stock_qs}
        all_tickers = list(ticker_to_id.keys())
        logger.info(f"Loaded {len(all_tickers)} tickers from DB slice.")

        # 2. Existing records for market_cap
        existing_map = {}  # (stock_id, 'market_cap') -> existing StockFundamentalsData.id
        existing_qs = StockFundamentalsData.objects.filter(
            stock_id__in=ticker_to_id.values(),
            metric_name="market_cap",
            date__isnull=True
        ).values('id', 'stock_id', 'metric_name')
        for row in existing_qs:
            existing_map[(row['stock_id'], row['metric_name'])] = row['id']

        # We'll collect updated/created items here
        to_update = []
        to_create = []

        # 3. Fetch each ticker, one by one
        backoff_base = 5  # starting backoff in seconds
        count = 0
        for i, ticker in enumerate(all_tickers, start=1):
            count += 1
            print(f"count: {count}| ticker: {ticker}")
            stock_id = ticker_to_id[ticker]
            logger.info(f"[{i}/{len(all_tickers)}] Fetching data for ticker: {ticker}")

            # 3a. Attempt a yfinance fetch with exponential backoff
            backoff = backoff_base
            ticker_data = None
            while True:
                try:
                    ticker_obj = yf.Ticker(ticker)
                    ticker_data = ticker_obj.info
                    break  # success
                except YFRateLimitError:
                    logger.warning(f"Rate limit for {ticker}. Sleeping {backoff}s, then retry.")
                    time.sleep(40)
                    backoff = min(backoff * 2, 300)  # up to 5 min
                except Exception as e:
                    logger.error(f"Error fetching {ticker}: {e}")
                    break  # skip this ticker

            if not ticker_data:
                # Could not fetch, skip to next
                continue

            # 3b. Extract marketCap
            market_cap = ticker_data.get('marketCap', None)
            print(f"market cap: {market_cap}")

            # 3c. Convert/validate
            value_decimal, is_null, skip = handle_value(
                ticker, "market_cap", None, market_cap, logger
            )
            if skip:
                continue  # skip storing

            # 3d. Build update/create
            map_key = (stock_id, "market_cap")
            if map_key in existing_map:
                to_update.append(
                    StockFundamentalsData(
                        id=existing_map[map_key],
                        value=value_decimal,
                        is_null=is_null
                    )
                )
            else:
                to_create.append(
                    StockFundamentalsData(
                        stock_id=stock_id,
                        metric_name="market_cap",
                        date=None,
                        value=value_decimal,
                        is_null=is_null
                    )
                )

            # 3e. Sleep a few seconds before moving on
            # Increase this if you're still seeing 429 errors
            if count % 300 == 0:
                print(f"Sleep applied | current_count: {count}")
                time.sleep(0.5)

        logger.info(f"Finished fetching. Prepared {len(to_update)} updates, {len(to_create)} creates.")

        # 4. Commit updates/creates
        if to_update or to_create:
            with transaction.atomic():
                if to_update:
                    StockFundamentalsData.objects.bulk_update(to_update, ['value', 'is_null'])
                    logger.info(f"Updated {len(to_update)} market_cap records.")
                if to_create:
                    StockFundamentalsData.objects.bulk_create(to_create)
                    logger.info(f"Created {len(to_create)} new market_cap records.")
        else:
            logger.info("Nothing to update or create.")

        elapsed = time.time() - start_time
        logger.info(f"update_stock_market_cap_single_thread completed in {elapsed:.2f}s.")

    except Exception as e:
        logger.exception(f"Error in update_stock_market_cap_single_thread: {e}")


def update_stock_eps_revenue():
    start_time = time.time()
    logger.info("Starting update_stock_eps_revenue...")

    try:
        stocks = Stock.objects.all().values('id', 'ticker')
        if not stocks:
            logger.warning("No stocks found in the database.")
            return

        ticker_to_id = {s['ticker']: s['id'] for s in stocks}
        tickers = list(ticker_to_id.keys())
        logger.info(f"Fetched {len(tickers)} tickers from database.")

        try:
            tickers_str = ' '.join(tickers)
            tickers_data = yf.Tickers(tickers_str)
            logger.info("Successfully fetched data from yfinance.")
        except Exception as e:
            logger.error(f"Error fetching data from yfinance: {e}")
            return

        # Gather existing records for basic_eps or total_revenue
        existing = StockFundamentalsData.objects.filter(
            stock_id__in=ticker_to_id.values()
        ).filter(
            metric_name__in=["basic_eps", "total_revenue"]
        ).values('id', 'stock_id', 'metric_name', 'date')

        existing_map = {}
        for item in existing:
            key_tuple = (item['stock_id'], item['metric_name'], item['date'])
            existing_map[key_tuple] = item['id']

        to_update = []
        to_create = []

        for ticker in tickers:
            stock_id = ticker_to_id[ticker]
            stock_data = tickers_data.tickers.get(ticker)
            if not stock_data:
                logger.warning(f"No data returned for ticker: {ticker}")
                continue

            quarterly_financials = stock_data.quarterly_financials
            if (quarterly_financials is None) or quarterly_financials.empty:
                logger.info(f"No quarterly financials for {ticker}.")
                continue

            # Identify the latest quarter from the columns
            # Typically the first column is the newest, but double-check your environment.
            latest_quarter = quarterly_financials.columns[0]  # e.g. 2024-12-31
            quarter_date = latest_quarter.date()  # Convert to python date
            logger.info(f"quarter_date: {quarter_date} | ticker: {ticker}")

            # --- Basic EPS ---
            if "Basic EPS" in quarterly_financials.index:
                val = quarterly_financials.loc["Basic EPS", latest_quarter]  # single value
                value_decimal, is_null, skip = handle_value(ticker, "basic_eps", quarter_date, val, logger)
                if not skip:
                    mk = (stock_id, "basic_eps", quarter_date)
                    if mk in existing_map:
                        to_update.append(
                            StockFundamentalsData(
                                id=existing_map[mk],
                                value=value_decimal,
                                is_null=is_null
                            )
                        )
                    else:
                        to_create.append(
                            StockFundamentalsData(
                                stock_id=stock_id,
                                metric_name="basic_eps",
                                date=quarter_date,
                                value=value_decimal,
                                is_null=is_null
                            )
                        )

            # --- Total Revenue ---
            if "Total Revenue" in quarterly_financials.index:
                val = quarterly_financials.loc["Total Revenue", latest_quarter]
                value_decimal, is_null, skip = handle_value(ticker, "total_revenue", quarter_date, val, logger)
                if not skip:
                    mk = (stock_id, "total_revenue", quarter_date)
                    if mk in existing_map:
                        to_update.append(
                            StockFundamentalsData(
                                id=existing_map[mk],
                                value=value_decimal,
                                is_null=is_null
                            )
                        )
                    else:
                        to_create.append(
                            StockFundamentalsData(
                                stock_id=stock_id,
                                metric_name="total_revenue",
                                date=quarter_date,
                                value=value_decimal,
                                is_null=is_null
                            )
                        )

        logger.info(f"Prepared {len(to_update)} updates, {len(to_create)} creates (EPS/Revenue).")

        # Commit to DB
        with transaction.atomic():
            if to_update:
                StockFundamentalsData.objects.bulk_update(to_update, ['value', 'is_null'])
                logger.info(f"Updated {len(to_update)} records for EPS/Revenue.")
            if to_create:
                StockFundamentalsData.objects.bulk_create(to_create)
                logger.info(f"Created {len(to_create)} new records for EPS/Revenue.")

        logger.info(f"update_stock_eps_revenue completed in {time.time() - start_time:.2f}s.")

    except Exception as e:
        logger.exception(f"Error in update_stock_eps_revenue: {e}")


"""
Utils functions to store/update Calculated metrics for all the stocks in DB.
"""


def calculate_price_change(latest_close, past_close):

    try:
        if past_close == 0:
            logger.error("Past close price is zero, cannot calculate percentage change.")
            return None
        percent_change = ((latest_close - past_close) / past_close) * 100
        return percent_change
    except Exception as e:
        logger.error(f"Error calculating percent_change: {str(e)}")
        return


def calculate_and_store_metrics():

    start_time = time.time()
    logger.info("Starting calculation of metrics for all stocks.")

    try:
        # Define the metrics to calculate
        metrics = [
            ('price_rating', calculate_price_change)
            # Add more metrics here as needed
        ]

        # Define the time delta for one year
        one_year = timedelta(days=365)

        # Get the current date
        today = timezone.now()

        # Retrieve all stocks that have historical data
        stocks_with_data = Stock.objects.filter(historical_data__isnull=False).distinct()
        total_stocks = stocks_with_data.count()
        logger.info(f"Number of stocks with historical data: {total_stocks}")

        if total_stocks == 0:
            logger.error("No stocks with historical data found. Exiting metric calculation.")
            return

        # List to store metric calculation results before conversion to DataFrame
        metrics_to_create = []

        # Iterate through each stock to calculate metrics
        for index, stock in enumerate(stocks_with_data, start=1):
            logger.info(f"Processing stock {index}/{total_stocks}: {stock.ticker}")

            # Get the latest historical data entry
            latest_entry = stock.historical_data.order_by('-datetime').first()
            if not latest_entry:
                logger.warning(f"No latest historical data found for stock: {stock.ticker}")
                continue

            latest_close = latest_entry.close_price
            latest_date = latest_entry.datetime

            # Calculate the date one year ago from the latest date
            one_year_ago_date = latest_date - one_year

            # Retrieve the historical data closest to one year ago
            past_entry = stock.historical_data.filter(datetime__lte=one_year_ago_date).order_by('-datetime').first()
            if not past_entry:
                logger.warning(f"No historical data from one year ago for stock: {stock.ticker}")
                continue

            past_close = past_entry.close_price

            # Dictionary to hold results for this stock
            stock_metrics = {'stock': stock}

            # Calculate each metric
            for metric_key, metric_func in metrics:
                if metric_key == 'price_rating':
                    percent_change = metric_func(latest_close, past_close)
                    if percent_change is None:
                        logger.error(f"Failed to calculate {metric_key} for stock: {stock.ticker}")
                        continue
                    # Store the raw value, we'll convert to percentile later
                    stock_metrics['price_rating'] = percent_change
                else:
                    # Placeholder for other metrics
                    pass

            metrics_to_create.append(stock_metrics)

        if not metrics_to_create:
            logger.error("No metrics calculated for any stocks. Exiting.")
            return

        # Convert results to a DataFrame
        df = pd.DataFrame(metrics_to_create)
        logger.info(f"Calculated metrics for {len(df)} stocks.")

        # Calculate percentile ranks for 'price_rating'
        if 'price_rating' in df.columns:
            # Convert to percentile (0-100), higher percent_change => higher percentile
            df['price_rating_percentile'] = df['price_rating'].rank(method='min', pct=True, ascending=True) * 100
            # Round down to nearest integer
            # df['price_rating_percentile'] = df['price_rating_percentile'].astype(int)
            df['price_rating_percentile'] = df['price_rating_percentile'].round(2)

            # Force any 100 to become 99
            df.loc[df['price_rating_percentile'] == 100, 'price_rating_percentile'] = 99

            logger.info("Calculated price_rating percentiles (100 -> 99).")

        # Delete existing 'price_rating' entries to prevent duplication
        CalculatedMetrics.objects.filter(key='price_rating').delete()
        logger.info("Deleted existing 'price_rating' entries from CalculatedMetrics.")

        # Prepare CalculatedMetrics instances
        metrics_entries = []
        for _, row in df.iterrows():
            stock = row['stock']
            # For each metric in the original metrics list
            for metric_key, _ in metrics:
                if metric_key == 'price_rating':
                    percentile_value = row.get('price_rating_percentile')
                    if percentile_value is not None:
                        # Create a new CalculatedMetrics instance
                        metrics_entries.append(
                            CalculatedMetrics(
                                stock=stock,
                                key=metric_key,
                                value=percentile_value
                            )
                        )
                else:
                    # Handle other metrics as needed
                    pass

        if metrics_entries:
            with transaction.atomic():
                # Use bulk_create with ignore_conflicts=True if you want to avoid duplicates
                CalculatedMetrics.objects.bulk_create(metrics_entries, ignore_conflicts=True)
            logger.info(f"Inserted {len(metrics_entries)} new 'price_rating' records into CalculatedMetrics.")
        else:
            logger.info("No new 'price_rating' records to insert.")

    except Exception as e:
        logger.error(f"Error calculating and storing metrics: {str(e)}")

    end_time = time.time()
    elapsed_time = end_time - start_time
    logger.info(f"Completed calculation of metrics in {elapsed_time:.2f} seconds.")


def chunk_list(lst, chunk_size=50):
    """
    Yields successive chunk_size-sized chunks from a list.
    """
    for i in range(0, len(lst), chunk_size):
        yield lst[i : i + chunk_size]


def bulk_create_in_chunks(model, instances, chunk_size=1000):
    """
    Bulk-create 'instances' in smaller chunks to reduce memory/CPU spikes.
    """
    for i in range(0, len(instances), chunk_size):
        model.objects.bulk_create(instances[i : i + chunk_size], ignore_conflicts=True)


"""
Utils functions to store/update Earning Rating for all the stocks in DB.
"""


def compute_percent_change(new_val, old_val):
    """
    Returns % change from old_val to new_val, or None if old_val is None or 0.
    """
    if old_val is None or old_val == 0:
        return None
    return ((new_val - old_val) / abs(old_val)) * 100


def get_eps_score(percent_change):
    """
    EPS Ranges (positive):
      0–25 => 1
      25–50 => 2
      50–100 => 3
      100–200 => 4
      200–400 => 5
      400+ => 6
    Negative % => negative of that score
    """
    if percent_change is None:
        return None
    sign = 1 if percent_change >= 0 else -1
    pct_abs = abs(percent_change)

    if pct_abs < 25:
        base = 1
    elif pct_abs < 50:
        base = 2
    elif pct_abs < 100:
        base = 3
    elif pct_abs < 200:
        base = 4
    elif pct_abs < 400:
        base = 5
    else:
        base = 6

    return sign * base


def get_revenue_score(percent_change):
    """
    Revenue Ranges (positive):
      0–20 => 1
      20–40 => 2
      40–60 => 3
      60–80 => 4
      80–100 => 5
      100–150 => 6
      150–200 => 7
      200–300 => 8
      300+ => 9
    Negative % => negative of that score
    """
    if percent_change is None:
        return None

    sign = 1 if percent_change >= 0 else -1
    pct_abs = abs(percent_change)

    if pct_abs < 20:
        base = 1
    elif pct_abs < 40:
        base = 2
    elif pct_abs < 60:
        base = 3
    elif pct_abs < 80:
        base = 4
    elif pct_abs < 100:
        base = 5
    elif pct_abs < 150:
        base = 6
    elif pct_abs < 200:
        base = 7
    elif pct_abs < 300:
        base = 8
    else:
        base = 9

    return sign * base


def get_latest_and_previous_quarters(stock):
    """
    Returns a list [latest_qtr_date, previous_qtr_date] if available.
    We'll look in QuarterlyFundamentalData for any relevant metrics
    and pick the top 2 distinct quarter_end_dates, descending by date.
    """
    valid_metrics = [
        "Basic EPS", "Adjusted EPS",
        "Total Revenue", "Operating Revenue"
    ]

    qs = (QuarterlyFundamentalData.objects
          .filter(stock__symbol=stock, metric_name__in=valid_metrics)
          .values_list('quarter_end_date', flat=True)
          .distinct()
          .order_by('-quarter_end_date'))

    quarter_dates = list(qs)
    # Return top 2 if we have them
    return quarter_dates[:2]  # could be [date1], or [date1,date2], or [] if no data


def year_ago_date(qtr_date):
    from datetime import date
    return date(qtr_date.year - 1, qtr_date.month, qtr_date.day)


def get_quarter_value(stock, quarter_date, metrics_priority):
    """
    For the given stock and quarter_date, return the value of the first
    metric in metrics_priority that exists, else None.
    metrics_priority might be ["Basic EPS", "EPS (Adjusted)"] or
    ["Total Revenue", "Operating Revenue"].
    """
    for metric in metrics_priority:
        qfd = QuarterlyFundamentalData.objects.filter(
            stock__symbol=stock,
            metric_name=metric,
            quarter_end_date=quarter_date
        ).first()
        if qfd:
            return float(qfd.value)
    return None


def calculate_earnings_rating_score(stock):
    """
    1) Identify latest and previous quarter dates from DB (if available).
    2) For each quarter date, find yoy EPS & yoy Revenue percent change.
    3) The latest quarter yoy => EPS score + Revenue score.
    4) Compare latest yoy vs. previous yoy => acceleration or deceleration.
    5) final_earnings_score = (eps_score + revenue_score + eps_acc + revenue_acc).
    Returns a dict with the breakdown or None if insufficient data.
    """
    # Get the two newest quarters from the DB
    quarters = get_latest_and_previous_quarters(stock)
    if len(quarters) < 2:
        # Not enough data to do full logic (need at least 2 quarters to compare acceleration)
        return None

    latest_q = quarters[0]
    prev_q = quarters[1]

    # Compute yoy % changes for LATEST quarter
    yoy_q_latest = year_ago_date(latest_q)
    eps_latest_new = get_quarter_value(stock, latest_q, ["Basic EPS", "Adjusted EPS"])
    eps_latest_old = get_quarter_value(stock, yoy_q_latest, ["Basic EPS", "Adjusted EPS"])
    eps_pct_change_latest = compute_percent_change(eps_latest_new, eps_latest_old)
    eps_score_latest = get_eps_score(eps_pct_change_latest)

    rev_latest_new = get_quarter_value(stock, latest_q, ["Total Revenue", "Operating Revenue"])
    rev_latest_old = get_quarter_value(stock, yoy_q_latest, ["Total Revenue", "Operating Revenue"])
    rev_pct_change_latest = compute_percent_change(rev_latest_new, rev_latest_old)
    rev_score_latest = get_revenue_score(rev_pct_change_latest)

    # Compute yoy % changes for PREVIOUS quarter (needed only for acceleration)
    yoy_q_prev = year_ago_date(prev_q)
    eps_prev_new = get_quarter_value(stock, prev_q, ["Basic EPS", "Adjusted EPS"])
    eps_prev_old = get_quarter_value(stock, yoy_q_prev, ["Basic EPS", "Adjusted EPS"])
    eps_pct_change_prev = compute_percent_change(eps_prev_new, eps_prev_old)

    rev_prev_new = get_quarter_value(stock, prev_q, ["Total Revenue", "Operating Revenue"])
    rev_prev_old = get_quarter_value(stock, yoy_q_prev, ["Total Revenue", "Operating Revenue"])
    rev_pct_change_prev = compute_percent_change(rev_prev_new, rev_prev_old)

    # Determine EPS acceleration: +1 if latest > prev, else -1
    # If either is None, you might default to 0 or handle differently
    if eps_pct_change_latest is not None and eps_pct_change_prev is not None:
        eps_acc = 1 if eps_pct_change_latest > eps_pct_change_prev else -1
    else:
        eps_acc = 0  # or some fallback

    # Determine Revenue acceleration: +2 if latest > prev, else -2
    if rev_pct_change_latest is not None and rev_pct_change_prev is not None:
        revenue_acc = 2 if rev_pct_change_latest > rev_pct_change_prev else -2
    else:
        revenue_acc = 0

    revenue_now_score = 0
    if rev_pct_change_latest is not None:
        if rev_pct_change_latest < 0:
            revenue_now_score = -1
        elif rev_pct_change_latest > 50:
            revenue_now_score = 1

    # Finally, sum up the final earning score
    # (If we have None for eps_score_latest or rev_score_latest, handle it)
    final_eps_score = eps_score_latest if eps_score_latest is not None else 0
    final_rev_score = rev_score_latest if rev_score_latest is not None else 0

    final_earnings_score = final_eps_score + final_rev_score + eps_acc + revenue_acc + revenue_now_score

    return {
        "latest_quarter": latest_q,
        "previous_quarter": prev_q,
        "latest_eps_pct_change": eps_pct_change_latest,
        "latest_eps_score": eps_score_latest,
        "previous_eps_pct_change": eps_pct_change_prev,
        "eps_acc": eps_acc,

        "latest_revenue_pct_change": rev_pct_change_latest,
        "latest_revenue_score": rev_score_latest,
        "previous_revenue_pct_change": rev_pct_change_prev,
        "revenue_acc": revenue_acc,

        "final_earnings_score": final_earnings_score,
    }


def calculate_earning_rating_for_all_stocks():

    stock_scores = {}
    all_stocks = Stock.objects.all()

    for stock in all_stocks:
        data = calculate_earnings_rating_score(stock.symbol)
        if data is not None:
            final_score = data["final_earnings_score"]
            if final_score is not None:
                stock_scores[stock.id] = final_score

    if not stock_scores:
        print("No stocks have enough data to compute an earnings score.")
        return


    scores_list = sorted(stock_scores.values())
    n = len(scores_list)

    score_to_rank = {}
    for i, score in enumerate(scores_list, start=1):
        score_to_rank[score] = i  # duplicates overwrite, so they get the highest rank


    percentile_results = {}
    for s_id, score_val in stock_scores.items():
        rank_index = score_to_rank[score_val]
        pct = (rank_index / n) * 100
        if pct == 100:
            pct = 99
        percentile_results[s_id] = pct

    with transaction.atomic():
        for s_id, pct_val in percentile_results.items():
            stock_obj = all_stocks.get(id=s_id)

            from decimal import Decimal
            pct_decimal = Decimal(str(round(pct_val, 2)))

            CalculatedMetrics.objects.update_or_create(
                stock=stock_obj,
                key='earning_rating',
                defaults={'value': pct_decimal}
            )

    print(f"Updated earning_rating for {len(percentile_results)} stocks.")


def calculate_investo_rating_for_all_stocks():

    all_stocks = Stock.objects.all()
    updated_count = 0

    with transaction.atomic():
        for stock in all_stocks:
            try:
                price_metric = CalculatedMetrics.objects.get(stock=stock, key='price_rating')
                earning_metric = CalculatedMetrics.objects.get(stock=stock, key='earning_rating')
            except CalculatedMetrics.DoesNotExist:
                continue

            price_rating = price_metric.value
            earning_rating = earning_metric.value

            investo_val = (price_rating + earning_rating) / Decimal('2.0')

            CalculatedMetrics.objects.update_or_create(
                stock=stock,
                key='investo_rating',
                defaults={'value': investo_val}
            )
            updated_count += 1

    print(f"Updated investo_rating for {updated_count} stocks.")


def sync_indices_to_db(event=None, context=None):

    INDEX_MAP = {
        "NIFTY 100": "^CNX100",
        "NIFTY 50": "^NSEI",
        "NIFTY BANK": "^NSEBANK",
        "SENSEX": "^BSESN",
    }

    tickers = list(INDEX_MAP.values())

    df = yf.download(
        tickers=tickers,
        interval="1d",
        period="5d",
        group_by="ticker",
        threads=True,
        auto_adjust=False,
    )

    results = []

    for ticker in tickers:
        tdf = df if ticker not in df else df[ticker]
        if tdf.empty:
            continue

        for idx, row in tdf.iterrows():
            IndexPrice.objects.update_or_create(
                ticker=ticker,
                date=idx.date(),
                defaults={
                    "open":   Decimal(str(row["Open"])) if not pd.isna(row["Open"]) else Decimal("0"),
                    "high":   Decimal(str(row["High"])) if not pd.isna(row["High"]) else Decimal("0"),
                    "low":    Decimal(str(row["Low"])) if not pd.isna(row["Low"]) else Decimal("0"),
                    "close":  Decimal(str(row["Close"])) if not pd.isna(row["Close"]) else Decimal("0"),
                    "volume": int(row["Volume"] or 0),
                },
            )
        results.append(f"{ticker}: {len(tdf)} row(s) synced")

    return results

# ---------------------------------------------------------------------------
# EPS and Revenue Sync
# ---------------------------------------------------------------------------

def parse_iso(date_str: str):
    """Parse YYYY-MM-DD → date, raise ValueError on bad format."""
    return datetime.strptime(date_str, "%Y-%m-%d").date()


def build_column_date_map(cols, latest_qe):
    """Map each column (by order) to its quarter-end date."""
    return {col: latest_qe - relativedelta(months=3 * i) for i, col in enumerate(cols)}


def db_has_quarter_or_newer(qe, metric_names=None) -> bool:

    qs = QuarterlyFundamentalData.objects
    if metric_names:
        if isinstance(metric_names, (list, tuple, set)):
            qs = qs.filter(metric_name__in=metric_names)
        else:
            qs = qs.filter(metric_name=metric_names)

    latest = qs.aggregate(mx=Max("quarter_end_date"))["mx"]
    return latest is not None and latest >= qe

# ---------------------------------------------------------------------------
# core importer
# ---------------------------------------------------------------------------

@transaction.atomic
def import_eps(excel_path, latest_qe) -> None:
    """Read EPS numbers from *excel_path* and upsert them for quarter *latest_qe*."""
    BASIC_COLS = [
        "Basic EPS Qtr",
        "Basic EPS 1Qtr Ago",
        "Basic EPS 2Qtr Ago",
        "Basic EPS 3Qtr Ago",
        "Basic EPS Qtr 1Yr Ago",
    ]
    ADJ_COLS = [
        "Earning Per Share Adjusted latest Qtr",
        "Earning Per Share Adjusted 1Qtr Ago",
        "Earning Per Share Adjusted 2Qtr Ago",
        "Earning Per Share Adjusted 3Qtr Ago",
        "Earning Per Share Adjusted 4Qtr Ago",
        "Earning Per Share Adjusted 5Qtr Ago",
        "Earning Per Share Adjusted 6Qtr Ago",
        "Earning Per Share Adjusted 7Qtr Ago",
        "Earning Per Share Adjusted 8Qtr Ago",
    ]

    BASIC_DATES = build_column_date_map(BASIC_COLS, latest_qe)
    ADJ_DATES = build_column_date_map(ADJ_COLS,   latest_qe)


    df = pd.read_excel(excel_path)

    required = ["NSE Code"] + BASIC_COLS + ADJ_COLS
    miss = [c for c in required if c not in df.columns]
    if miss:
        raise ValueError(f"Missing columns in sheet: {', '.join(miss)}")

    now = timezone.now()

    for idx, row in df.iterrows():
        code = str(row["NSE Code"]).strip()

        try:
            stock = Stock.objects.get(symbol=code)
        except Stock.DoesNotExist:
            print(f"[row {idx}] NSE '{code}' not found – skipped.")
            continue

        # basic EPS
        for col, q_end in BASIC_DATES.items():
            raw = row.get(col)
            if pd.isna(raw):
                continue
            try:
                val = float(raw)
            except (TypeError, ValueError):
                print(f"[row {idx}] Bad Basic EPS '{raw}' in '{col}' – skipped.")
                continue

            QuarterlyFundamentalData.objects.update_or_create(
                stock=stock,
                metric_name="Basic EPS",
                quarter_end_date=q_end,
                defaults={"value": val, "updated_at": now},
            )

        # adjusted EPS
        for col, q_end in ADJ_DATES.items():
            raw = row.get(col)
            if pd.isna(raw):
                continue
            try:
                val = float(raw)
            except (TypeError, ValueError):
                print(f"[row {idx}] Bad Adjusted EPS '{raw}' in '{col}' – skipped.")
                continue

            QuarterlyFundamentalData.objects.update_or_create(
                stock=stock,
                metric_name="Adjusted EPS",
                quarter_end_date=q_end,
                defaults={"value": val, "updated_at": now},
            )


_qtr_re = re.compile(r"(\d+)\s*Qtrs?", re.I)
_yr_re = re.compile(r"(\d+)\s*Yrs?|Year", re.I)
def quarters_ago(label: str) -> int:
    """
    Convert a column label such as
        'Operating Revenue 3Qtrs ago'   -> 3
        'Total Revenue Qtr 1Yr ago'     -> 4
        'Operating Revenue Qtr'         -> 0
    """
    if (m := _qtr_re.search(label)):
        return int(m.group(1))

    if (m := _yr_re.search(label)):
        years = int(m.group(1)) if m.group(1) else 1
        return years * 4

    return 0


@transaction.atomic
def import_revenue(excel_path, latest_qe) -> None:
    # column lists -----------------------------------------------------------
    TOTAL_COLS = [
        "Total Revenue Qtr",
        "Total Revenue 1Qtr ago",
        "Total Revenue 2Qtr ago",
        "Total Revenue 3Qtr ago",
        "Total Revenue 1Year ago",
    ]

    OPER_COLS = [
        "Operating Revenue Qtr",
        "Operating Revenue 1Qtr Ago",
        "Operating Revenue 2Qtrs ago",
        "Operating Revenue 3Qtrs ago",
        "Operating Revenue 5Qtrs ago",
        "Operating Revenue 6Qtrs ago",
        "Operating Revenue 7Qtrs ago",
        "Operating Revenue Qtr 1Yr ago",
        "Operating Revenue Qtr 2Yr ago",
    ]

    # read sheet -------------------------------------------------------------
    df = pd.read_excel(excel_path)

    required = ["NSE Code"] + TOTAL_COLS + OPER_COLS
    miss = [c for c in required if c not in df.columns]
    if miss:
        raise ValueError(f"Missing columns in sheet: {', '.join(miss)}")

    now = timezone.now()

    # pre-compute mapping col → date ----------------------------------------
    col_date = {}
    for col in TOTAL_COLS + OPER_COLS:
        q_back = quarters_ago(col)                         # 0,1,2,3,4,5…
        col_date[col] = latest_qe - relativedelta(months=3 * q_back)

    # loop rows --------------------------------------------------------------
    for idx, row in df.iterrows():
        symbol = str(row["NSE Code"]).strip()

        try:
            stock = Stock.objects.get(symbol=symbol)
        except Stock.DoesNotExist:
            print(f"[row {idx}] NSE '{symbol}' not found – skipped.")
            continue

        # -------- Total Revenue --------
        for col in TOTAL_COLS:
            raw = row.get(col)
            if pd.isna(raw):
                continue
            try:
                val = float(raw)
            except (TypeError, ValueError):
                print(f"[row {idx}] Bad Total Revenue '{raw}' in '{col}' – skipped.")
                continue

            QuarterlyFundamentalData.objects.update_or_create(
                stock=stock,
                metric_name="Total Revenue",
                quarter_end_date=col_date[col],
                defaults={"value": val, "updated_at": now},
            )

        # -------- Operating Revenue --------
        for col in OPER_COLS:
            raw = row.get(col)
            if pd.isna(raw):
                continue
            try:
                val = float(raw)
            except (TypeError, ValueError):
                print(f"[row {idx}] Bad Operating Revenue '{raw}' in '{col}' – skipped.")
                continue

            QuarterlyFundamentalData.objects.update_or_create(
                stock=stock,
                metric_name="Operating Revenue",
                quarter_end_date=col_date[col],
                defaults={"value": val, "updated_at": now},
            )


def sync_eps_data(json_path: str):
    if not os.path.isfile(json_path):
        return {"status": "error", "reason": f"JSON file '{json_path}' not found"}

    try:
        cfg = json.load(open(json_path, "r", encoding="utf-8"))
        latest_qe = parse_iso(cfg["latest_qe"])
    except Exception as exc:
        return {"status": "error", "reason": f"Bad JSON: {exc}"}

    excel = r"service/data/eps.xlsx"
    if not os.path.isfile(excel):
        return {"status": "error", "reason": f"Excel file '{excel}' not found"}

    # only look at EPS metrics
    if db_has_quarter_or_newer(latest_qe, ["Basic EPS", "Adjusted EPS"]):
        return {"status": "skipped", "reason": f"Quarter {latest_qe} already present"}

    try:
        import_eps(excel, latest_qe)
    except Exception as exc:
        return {"status": "error", "reason": str(exc)}

    return {"status": "ok"}


def sync_revenue_data(control_json: str):
    if not os.path.isfile(control_json):
        return {"status": "error", "reason": f"control JSON '{control_json}' missing"}

    try:
        cfg = json.load(open(control_json, encoding="utf-8"))
        latest = parse_iso(cfg["latest_qe"])
    except Exception as exc:
        return {"status": "error", "reason": f"bad JSON: {exc}"}

    excel = r"service/data/revenue.xlsx"
    if not os.path.isfile(excel):
        return {"status": "error", "reason": f"Excel file '{excel}' not found"}

    # only look at revenue metrics
    if db_has_quarter_or_newer(latest, ["Total Revenue", "Operating Revenue"]):
        return {"status": "skipped", "reason": f"quarter {latest} already present"}

    try:
        import_revenue(excel, latest)
    except Exception as exc:
        return {"status": "error", "reason": str(exc)}

    return {"status": "ok"}
