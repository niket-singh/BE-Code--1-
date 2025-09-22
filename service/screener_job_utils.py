import datetime
import logging
import math
import time


from service.models import IPO, BigPlayers, Stock, MomentumData, StockFundamentalsData, TickerCriteriaData
from service.screener_utils import get_filtered_data, get_filtered_data_for_big_players, get_weekly_breakout_data, \
    get_ipo_data, get_breakout_soon_data, get_daily_breakout_data, sync_market_trend_weekly, sync_market_trend_daily
from service.utils import get_top_momentum_stocks

logger = logging.getLogger(__name__)


def schedule_momentum_30_days_job():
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

            if pr is not None and math.isnan(pr):
                pr = None
            if er is not None and math.isnan(er):
                er = None
            if ir is not None and math.isnan(ir):
                ir = None

            momentum_entries_30.append(MomentumData(
                symbol=item['symbol'],
                latest_price=item['latest_price'],
                change=item['change'],
                pct_change=item['pct_change'],
                price_rating=pr,
                earning_rating=er,
                investo_rating=ir,
                market_cap=market_cap_map.get(item['symbol'], None),
                period='30_days'
            ))

        MomentumData.objects.bulk_create(momentum_entries_30)

        total_time = time.time() - start_time
        logger.info(f"schedule_momentum_30_days_job completed in {total_time:.2f}s")

    except Exception as err:
        logger.error(f"Error in schedule_momentum_30_days_job: {err}")


def schedule_momentum_90_days_job():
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

            if pr is not None and math.isnan(pr):
                pr = None
            if er is not None and math.isnan(er):
                er = None
            if ir is not None and math.isnan(ir):
                ir = None

            momentum_entries_90.append(MomentumData(
                symbol=item['symbol'],
                latest_price=item['latest_price'],
                change=item['change'],
                pct_change=item['pct_change'],
                price_rating=pr,
                earning_rating=er,
                investo_rating=ir,
                market_cap=market_cap_map.get(item['symbol'], None),
                period='90_days'
            ))
        MomentumData.objects.bulk_create(momentum_entries_90)

        total_time = time.time() - start_time
        logger.info(f"schedule_momentum_90_days_job completed in {total_time:.2f}s")

    except Exception as err:
        logger.error(f"Error in schedule_momentum_90_days_job: {err}")


def schedule_ipo_screener_job():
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

    except Exception as err:
        logger.error(f"Error in schedule_ipo_screener_job: {err}")


def schedule_big_players_job():
    start_time = time.time()
    try:
        stocks = Stock.objects.filter(exchange='NSE')
        tickers_list = [stock.ticker for stock in stocks]
        tickers_list = list(set(tickers_list))

        fundamentals = StockFundamentalsData.objects.filter(
            metric_name='market_cap',
            stock__ticker__in=tickers_list
        )
        market_cap_map = {item.stock.symbol: item.value for item in fundamentals}

        big_players_data = get_filtered_data_for_big_players()

        big_player_entries = [
            BigPlayers(
                symbol=item['symbol'],
                latest_price=item['latest_price'],
                change=item['change'],
                pct_change=item['pct_change_30'],
                market_cap=market_cap_map.get(item['symbol'], None)
            )
            for item in big_players_data
        ]
        BigPlayers.objects.bulk_create(big_player_entries)

        total_time = time.time() - start_time
        logger.info(f"schedule_big_players_job completed in {total_time:.2f}s")

    except Exception as err:
        logger.error(f"Error in schedule_big_players_job: {err}")


def schedule_weekly_breakout_job():
    start_time = time.time()
    try:

        weekly_breakout_data_response = get_weekly_breakout_data()
        logger.info(weekly_breakout_data_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_weekly_breakout_job completed in {total_time:.2f}s")

    except Exception as err:
        logger.error(f"Error in schedule_weekly_breakout_job: {err}")


def schedule_ipo_data_job():
    start_time = time.time()
    try:
        ipo_data_response = get_ipo_data()
        logger.info(ipo_data_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_ipo_data_job completed in {total_time:.2f}s")

    except Exception as err:
        logger.error(f"Error in schedule_ipo_data_job: {err}")


def schedule_breakout_soon_job():
    start_time = time.time()
    try:
        breakout_soon_response = get_breakout_soon_data()
        logger.info(breakout_soon_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_breakout_soon_job completed in {total_time:.2f}s")

    except Exception as err:
        logger.error(f"Error in schedule_breakout_soon_job: {err}")


def schedule_daily_breakout_job():
    start_time = time.time()
    try:
        breakout_daily_response = get_daily_breakout_data()
        logger.info(breakout_daily_response)

        total_time = time.time() - start_time
        logger.info(f"schedule_daily_breakout_job completed in {total_time:.2f}s")

    except Exception as err:
        logger.error(f"Error in schedule_daily_breakout_job: {err}")


def schedule_screener_jobs():
    try:
        start_time = time.time()

        schedule_momentum_30_days_job()
        schedule_momentum_90_days_job()
        schedule_ipo_data_job()
        schedule_ipo_screener_job()
        schedule_weekly_breakout_job()
        schedule_daily_breakout_job()
        schedule_big_players_job()
        schedule_breakout_soon_job()
        sync_market_trend_weekly()
        sync_market_trend_daily()

        logger.info(f"All tasks completed successfully in {time.time() - start_time} seconds.")

    except Exception as err:
        logger.error(f"Error executing scheduled tasks: {err}")

