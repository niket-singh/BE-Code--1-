import json
import math
import os
import django
import pandas as pd
import requests

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "stocks.settings")
django.setup()

import time
import logging
import datetime
from django.utils import timezone
from service.utils import get_top_momentum_stocks
from service.models import (
    IPO,
    BigPlayers,
    Stock,
    MomentumData,
    StockFundamentalsData,
    ScreenerJobLog, HistoricalData,
)
from service.screener_utils import (
    get_filtered_data,
    get_filtered_data_for_big_players,
    get_weekly_breakout_data,
    get_ipo_data,
    get_breakout_soon_data,
    get_daily_breakout_data, sync_market_trend_weekly, sync_market_trend_daily, sync_reversal_screener_data,
    sync_30_day_sector_data,
)
from service.scheduler_sdk.scheduler_jobs import (
    historical_data_synchronization_job,
    stock_synchronization_job
)
from service.data_utils import (
    calculate_and_store_metrics,
    update_stock_market_cap, calculate_investo_rating_for_all_stocks, calculate_earning_rating_for_all_stocks,
    sync_indices_to_db, DEFAULT_SET_INDEX, DEFAULT_BATCH_SIZE, sync_revenue_data, sync_eps_data, store_historical_data
)


logger = logging.getLogger(__name__)


def schedule_stock_synchronization_job():
    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_stock_synchronization_job",
        status="Started"
    )
    start_time = time.time()
    try:
        stock_synchronization_job()

        total_time = time.time() - start_time
        logger.info(f"schedule_stock_synchronization_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_stock_synchronization_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


# def schedule_historical_data_synchronization_job():
#     log_entry = ScreenerJobLog.objects.create(
#         job_name="schedule_historical_data_synchronization_job",
#         status="Started"
#     )
#     start_time = time.time()
#     try:
#         historical_data_synchronization_job()
#         total_time = time.time() - start_time
#         logger.info(f"schedule_historical_data_synchronization_job completed in {total_time:.2f}s")
#
#         log_entry.status = "Completed"
#         log_entry.end_time = timezone.now()
#         log_entry.time_taken_seconds = total_time
#         log_entry.save()
#
#     except Exception as err:
#         logger.error(f"Error in schedule_historical_data_synchronization_job: {err}")
#         log_entry.status = "Failed"
#         log_entry.end_time = timezone.now()
#         log_entry.time_taken_seconds = time.time() - start_time
#         log_entry.error_message = str(err)
#         log_entry.save()


MARKETCAP_API_URL = "http://127.0.0.1:8000/api/service/market-cap-sync/"
TIMEOUT = 30
HEADERS = {"Content-Type": "application/json"}


def schedule_update_stock_market_cap_synchronization_job(event=None, context=None):

    set_idx = int(event.get("set_index", 0))
    batch_sz = int(event.get("batch_size", 100))

    log_entry = ScreenerJobLog.objects.create(
        job_name=f"market_cap_sync_set{set_idx}",
        status="Started"
    )
    start_time = time.time()

    try:
        resp = requests.post(
            MARKETCAP_API_URL,
            json={"set_index": set_idx, "batch_size": batch_sz},
            timeout=TIMEOUT,
            headers=HEADERS
        )
        resp.raise_for_status()

        total_time = time.time() - start_time
        logger.info(f"Batch {set_idx} completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Batch {set_idx} failed: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_calculate_and_store_metrics_synchronization_job():
    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_calculate_and_store_metrics_synchronization_job",
        status="Started"
    )
    start_time = time.time()
    try:
        calculate_and_store_metrics()
        calculate_earning_rating_for_all_stocks()
        calculate_investo_rating_for_all_stocks()
        total_time = time.time() - start_time
        logger.info(f"schedule_calculate_and_store_metrics_synchronization_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_calculate_and_store_metrics_synchronization_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_momentum_30_days_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_momentum_30_days_job",
        status="Started"
    )

    start_time = time.time()
    try:
        end_date = datetime.datetime.now()
        start_date = end_date - datetime.timedelta(days=5 * 365)

        stocks = Stock.objects.filter(exchange='NSE').only('ticker', 'token')
        tickers_list = [stock.ticker for stock in stocks]
        tickers_list = list(set(tickers_list))  # unique

        fundamentals = StockFundamentalsData.objects.filter(
            metric_name='market_cap',
            stock__ticker__in=tickers_list
        )
        market_cap_map = {item.stock.ticker: item.value for item in fundamentals}

        result_30_days = get_top_momentum_stocks(30, stocks, market_cap_map)
        data_30_days = result_30_days.get('data', [])

        momentum_entries_30 = []
        for item in data_30_days:
            # Convert any float NaN rating to None
            pr = item['price_rating']
            er = item['earning_rating']
            ir = item['investo_rating']

            if pr is not None:
                if math.isnan(pr):
                    pr = None
                else:
                    pr = int(pr)

            if er is not None:
                if math.isnan(er):
                    er = None
                else:
                    er = int(er)

            if ir is not None:
                if math.isnan(ir):
                    ir = None
                else:
                    ir = int(ir)

            momentum_entries_30.append(MomentumData(
                symbol=item['symbol'],
                latest_price=item['latest_price'],
                change=item['change'],
                pct_change=item['pct_change'],
                performance_change=item['performance_change'],
                performance_pct_change=item['performance_pct_change'],
                price_rating=pr,
                earning_rating=er,
                investo_rating=ir,
                market_cap=market_cap_map.get(item['symbol'], None),
                period='30_days'
            ))

        MomentumData.objects.bulk_create(momentum_entries_30)

        total_time = time.time() - start_time
        logger.info(f"schedule_momentum_30_days_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_momentum_30_days_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_momentum_90_days_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_momentum_90_days_job",
        status="Started"
    )

    start_time = time.time()
    try:
        end_date = datetime.datetime.now()
        start_date = end_date - datetime.timedelta(days=5 * 365)

        stocks = Stock.objects.filter(exchange='NSE').only('ticker', 'token')
        tickers_list = [stock.ticker for stock in stocks]
        tickers_list = list(set(tickers_list))

        fundamentals = StockFundamentalsData.objects.filter(
            metric_name='market_cap',
            stock__ticker__in=tickers_list
        )
        market_cap_map = {item.stock.ticker: item.value for item in fundamentals}

        result_90_days = get_top_momentum_stocks(90, stocks, market_cap_map)
        data_90_days = result_90_days.get('data', [])

        momentum_entries_90 = []
        for item in data_90_days:
            # Convert any float NaN rating to None
            pr = item['price_rating']
            er = item['earning_rating']
            ir = item['investo_rating']

            if pr is not None:
                if math.isnan(pr):
                    pr = None
                else:
                    pr = int(pr)

            if er is not None:
                if math.isnan(er):
                    er = None
                else:
                    er = int(er)

            if ir is not None:
                if math.isnan(ir):
                    ir = None
                else:
                    ir = int(ir)

            momentum_entries_90.append(MomentumData(
                symbol=item['symbol'],
                latest_price=item['latest_price'],
                change=item['change'],
                pct_change=item['pct_change'],
                performance_change=item['performance_change'],
                performance_pct_change=item['performance_pct_change'],
                price_rating=pr,
                earning_rating=er,
                investo_rating=ir,
                market_cap=market_cap_map.get(item['symbol'], None),
                period='90_days'
            ))
        MomentumData.objects.bulk_create(momentum_entries_90)

        total_time = time.time() - start_time
        logger.info(f"schedule_momentum_90_days_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_momentum_90_days_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_ipo_screener_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_ipo_screener_job",
        status="Started"
    )

    start_time = time.time()
    try:
        ipo_data = get_filtered_data()
        ipo_data_entries = [
            IPO(
                symbol=item['symbol'],
                latest_price=item['latest_price'],
                change=item['change'],
                pct_change=item['calculated_pct_change'],
                market_cap=item['market_cap']
            )
            for item in ipo_data
        ]
        IPO.objects.bulk_create(ipo_data_entries)

        total_time = time.time() - start_time
        logger.info(f"schedule_ipo_screener_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_ipo_screener_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_big_players_job():

    log_entry = ScreenerJobLog.objects.create(job_name="schedule_big_players_job", status="Started")
    start_time = time.time()
    try:
        stocks = Stock.objects.filter(exchange='NSE')
        tickers_list = list({s.ticker for s in stocks})

        fundamentals = StockFundamentalsData.objects.filter(
            metric_name='market_cap',
            stock__ticker__in=tickers_list
        )
        market_cap_map = {f.stock.ticker: f.value for f in fundamentals}

        big_players_data = get_filtered_data_for_big_players()

        big_player_entries = []
        for item in big_players_data:
            pr = item['price_rating'];  pr = None if pr is not None and math.isnan(pr) else (int(pr) if pr is not None else None)
            er = item['earning_rating']; er = None if er is not None and math.isnan(er) else (int(er) if er is not None else None)
            ir = item['investo_rating']; ir = None if ir is not None and math.isnan(ir) else (int(ir) if ir is not None else None)

            big_player_entries.append(
                BigPlayers(
                    symbol=item['symbol'],
                    latest_price=item['latest_price'],
                    change=item['change_1d'],
                    pct_change=item['pct_change_1d'],
                    performance_change=item['performance_change'],
                    performance_pct_change=item['performance_pct_change'],
                    market_cap=market_cap_map.get(item['symbol']),
                    price_rating=pr,
                    earning_rating=er,
                    investo_rating=ir
                )
            )

        BigPlayers.objects.bulk_create(big_player_entries)

        total_time = time.time() - start_time
        logger.info(f"schedule_big_players_job completed in {total_time:.2f}s")
        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_big_players_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_weekly_breakout_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_weekly_breakout_job",
        status="Started"
    )

    start_time = time.time()
    try:
        weekly_breakout_data_response = get_weekly_breakout_data()
        logger.info(weekly_breakout_data_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_weekly_breakout_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_weekly_breakout_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_ipo_data_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_ipo_data_job",
        status="Started"
    )

    start_time = time.time()
    try:
        ipo_data_response = get_ipo_data()
        logger.info(ipo_data_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_ipo_data_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_ipo_data_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_breakout_soon_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_breakout_soon_job",
        status="Started"
    )

    start_time = time.time()
    try:
        breakout_soon_response = get_breakout_soon_data()
        logger.info(breakout_soon_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_breakout_soon_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_breakout_soon_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_daily_breakout_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_daily_breakout_job",
        status="Started"
    )

    start_time = time.time()
    try:
        breakout_daily_response = get_daily_breakout_data()
        logger.info(breakout_daily_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_daily_breakout_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_daily_breakout_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_market_trend_weekly_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_market_trend_weekly_job",
        status="Started"
    )

    start_time = time.time()
    try:
        market_trend_response = sync_market_trend_weekly()
        logger.info(market_trend_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_market_trend_weekly_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_market_trend_weekly_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_market_trend_daily_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_market_trend_daily_job",
        status="Started"
    )

    start_time = time.time()
    try:
        market_trend_response = sync_market_trend_daily()
        logger.info(market_trend_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_market_trend_daily_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_market_trend_daily_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_reversal_screener_data_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_reversal_screener_data_job",
        status="Started"
    )

    start_time = time.time()
    try:
        reversal_data_response = sync_reversal_screener_data()
        logger.info(reversal_data_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_reversal_screener_data_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_reversal_screener_data_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_sync_30_day_sector_data_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_sync_30_day_sector_data_job",
        status="Started"
    )

    start_time = time.time()
    try:
        thirty_day_sector_data_response = sync_30_day_sector_data()
        logger.info(thirty_day_sector_data_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_sync_30_day_sector_data_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_sync_30_day_sector_data_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


#ToDo:
"""
Data for these indices are not available - only 1 day data is there.
# NIFTYPVTBANK.NS, NIFTY_OIL_AND_GAS.NS, NIFTY_HEALTHCARE.NS, NI15., NIFTY_CPSE.NS, NIFTY_CONSR_DURBL.NS, ^CNX200, ^CNXSC, ^CNXPHARMA
"""


def schedule_sync_indices_to_db_job():

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_sync_indices_to_db_job",
        status="Started"
    )

    start_time = time.time()
    try:
        sync_indices = sync_indices_to_db()
        logger.info(f"Indices Data Sync successful: {sync_indices}")

        total_time = time.time() - start_time
        logger.info(f"schedule_sync_indices_to_db_job completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_sync_indices_to_db_job: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_sync_revenue_data(control_json):

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_sync_revenue_data",
        status="Started"
    )

    start_time = time.time()
    try:
        sync_data = sync_revenue_data(control_json)
        logger.info(f"Revenue data sync successfull: {sync_data}")

        total_time = time.time() - start_time
        logger.info(f"schedule_sync_revenue_data completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_sync_revenue_data: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


def schedule_sync_eps_data(control_json):

    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_sync_eps_data",
        status="Started"
    )

    start_time = time.time()
    try:
        sync_data = sync_eps_data(control_json)
        logger.info(f"EPS data sync successfull: {sync_data}")

        total_time = time.time() - start_time
        logger.info(f"schedule_sync_eps_data completed in {total_time:.2f}s")

        log_entry.status = "Completed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = total_time
        log_entry.save()

    except Exception as err:
        logger.error(f"Error in schedule_sync_eps_data: {err}")
        log_entry.status = "Failed"
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.error_message = str(err)
        log_entry.save()


HIST_API_URL = "http://127.0.0.1:8000/api/service/synchronize-historical-data/"
HEADERS = {"Content-Type": "application/json"}

CHUNK_SIZE = 50


def json_payload_to_dataframe(payload):

    frames = {}

    for ticker, rows in payload.items():
        if not rows:
            continue

        df = pd.DataFrame(rows)

        date_col = "Date" if "Date" in df.columns else "date"

        df[date_col] = pd.to_datetime(df[date_col])
        df.set_index(date_col, inplace=True)

        frames[ticker] = df

    if not frames:
        return pd.DataFrame()

    if len(frames) == 1:
        return next(iter(frames.values()))

    return pd.concat(frames.values(), axis=1, keys=frames.keys())


def run_synchronization_via_api(job_index: int = 0, total_jobs: int = 1) -> None:
    """
    Pull all tickers, keep only the slice assigned to this shard, then
    hit the REST endpoint in 50-symbol chunks.
    """
    # every shard sees the same ordering → no overlap, no gaps
    tickers = sorted(Stock.objects.values_list("ticker", flat=True))

    if not tickers:
        logger.warning("No tickers found.")
        return

    # slice like  tickers[0::5], tickers[1::5], …
    tickers = tickers[job_index :: total_jobs]

    if not tickers:
        logger.info("Shard %d has no tickers to process.", job_index)
        return

    chunks = [tickers[i : i + CHUNK_SIZE] for i in range(0, len(tickers), CHUNK_SIZE)]

    for idx, chunk in enumerate(chunks, start=1):
        logger.info("Requesting chunk %d / %d …", idx, len(chunks))
        try:
            resp = requests.post(
                HIST_API_URL,
                json={"tickers": chunk},
                headers=HEADERS,
                timeout=TIMEOUT,
            )
            if resp.status_code == 204:
                logger.info("Chunk %d returned 204 (no data)", idx)
                continue
            resp.raise_for_status()
        except Exception as exc:
            logger.warning("HTTP error on chunk %d: %s", idx, exc)
            continue

        payload = resp.json().get("data", {})
        df = json_payload_to_dataframe(payload)

        if df.empty:
            logger.info("Empty data for chunk %d", idx)
            continue

        if df.columns.nlevels == 1:
            df = df[df["Open"].notna()]
        else:
            open_slice = df.xs("Open", level=1, axis=1)
            df = df[open_slice.notna().any(axis=1)]

        if df.empty:
            logger.info("All rows in chunk %d lacked Open; skipped.", idx)
            continue

        store_historical_data(df)

        logger.info("Chunk %d saved (%d rows).", idx, len(df))


def schedule_historical_data_synchronization_job(event, context=None):
    job_index = int(event.get("job_index", os.getenv("JOB_INDEX", "0")))
    total_jobs = int(event.get("total_jobs", os.getenv("TOTAL_JOBS", "1")))
    log_entry = ScreenerJobLog.objects.create(
        job_name="schedule_historical_data_synchronization_job",
        status="Started")
    start_time = time.time()
    try:
        run_synchronization_via_api(job_index, total_jobs)
        log_entry.status = "Completed"
    except Exception as err:
        logger.error("Error in schedule_historical_data_synchronization_job: %s", err)
        log_entry.status = "Failed"
        log_entry.error_message = str(err)
    finally:
        log_entry.end_time = timezone.now()
        log_entry.time_taken_seconds = time.time() - start_time
        log_entry.save()
