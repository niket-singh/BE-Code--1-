import gc
import time
from decimal import Decimal
import logging

import numpy as np
import pandas as pd
import pytz
from django.db import transaction
from django.db.models import OuterRef, Subquery
from django.http import JsonResponse
from django.shortcuts import get_object_or_404
from dateutil.parser import parse as parse_datetime
from rest_framework import viewsets, status
import pyotp
from datetime import datetime, timedelta, timezone
import json
import yfinance as yf
import http.client
from rest_framework.response import Response
from service.constants import *
from service.data_utils import fetch_stocks_data, \
    store_historical_data, calculate_and_store_metrics, chunk_list, update_stock_market_cap, calculate_earning_rating_for_all_stocks, calculate_investo_rating_for_all_stocks
from service.models import IPO, BigPlayers, MomentumData, StockFundamentalsData, TickerCriteriaData, Stock, \
    BreakoutSoonWeekly, IPOData, HistoricalData, BreakoutSoonData, DailyBreakoutData, CalculatedMetrics, \
    MarketTrendWeekly, MarketTrendDaily, ReversalData, ThirtyDaySectorData, Trade, Ledger, User, IndexPrice
from service.serializers import MomentumDataSerializer, TradeSerializer, LedgerSerializer, IndexPriceSerializer, \
    IndexSnapshotSerializer, StockDownloadSerializer, MarketCapSyncRequestSerializer
from service.utils import get_nifty_50_stocks, get_nifty_200_stocks, calculate_magic_number_for_tickers, \
    historical_data, obj, get_nse_stocks
from rest_framework import viewsets
from django.db.models import Max
from service.screener_job_utils import schedule_screener_jobs
from django.db.models.functions import Coalesce
from django.db.models import OuterRef, Subquery, DecimalField
from django.contrib.auth import authenticate
from rest_framework_simplejwt.tokens import RefreshToken
from django.views.decorators.csrf import csrf_exempt
from rest_framework.permissions import IsAuthenticated, AllowAny


# nifty_50_data = get_nifty_50_stocks()
nifty_50_data = None
# nifty_200 = get_nifty_200_stocks()
nifty_200 = None
# nse_data = get_nse_stocks()
nse_data = None
logger = logging.getLogger(__name__)


def login():
    """
    Function to login and return AUTH and FEED tokens.
    """
    username = APP_USER
    pwd = PWD
    token = TOKEN
    data = obj.generateSession(username, pwd, pyotp.TOTP(token).now())
    refreshToken = data['data']['refreshToken']
    auth_token = data['data']['jwtToken']
    feed_token = obj.getfeedToken()
    return auth_token, feed_token


def market_data(token):
    """
    Function to fetch historical data and return it as a JSON string.
    """
    try:
        # token_list = nse_data['token'].tolist()
        token_list = nifty_50_data['token'].tolist()
        conn = http.client.HTTPSConnection("apiconnect.angelone.in")

        payload = {
            "mode": "FULL",
            "exchangeTokens": {
                "NSE": token_list
            }
        }

        json_payload = json.dumps(payload)

        headers = {
            'X-PrivateKey': API_KEY,  # Replace with your actual API key
            'Accept': 'application/json',
            'X-SourceID': 'WEB',
            'X-UserType': 'USER',
            'Authorization': f'{token}',  # Replace with your actual authorization token
            'Content-Type': 'application/json'
        }

        # Make the POST request
        conn.request("POST", "/rest/secure/angelbroking/market/v1/quote/", json_payload, headers)

        # Get the response
        res = conn.getresponse()
        data = res.read()

        # Print the response data

        # Close the connection
        conn.close()
        return (data.decode("utf-8"))

    except Exception as e:
        print("Market API failed: {}".format(e))
        return None  # Return None if there is an error


class DataSyncViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]
    def stock_synchronization(self, request):
        try:
            logger.info("Starting stock synchronization via API...")
            fetched_stocks = fetch_stocks_data()
            fetched_symbols = {stock['symbol'] for stock in fetched_stocks}

            current_stocks = Stock.objects.values_list('symbol', flat=True)
            current_symbols = set(current_stocks)

            symbols_to_delete = current_symbols - fetched_symbols
            symbols_to_add = fetched_symbols - current_symbols

            with transaction.atomic():
                if symbols_to_delete:
                    Stock.objects.filter(symbol__in=symbols_to_delete).delete()
                    logger.info(f"Deleted {len(symbols_to_delete)} stocks: {symbols_to_delete}")

                new_stocks = []
                if symbols_to_add:
                    new_stocks = [
                        Stock(
                            symbol=stock['symbol'],
                            token=stock['token'],
                            exchange=stock.get('exchange', 'NSE'),
                            ticker=stock.get('ticker', stock['symbol'] + ".NS"),
                        )
                        for stock in fetched_stocks if stock['symbol'] in symbols_to_add
                    ]
                    Stock.objects.bulk_create(new_stocks, batch_size=1000)
                    logger.info(f"Added {len(new_stocks)} new stocks.")

            logger.info("Stock synchronization via API completed successfully.")
            return Response(
                {"message": "Stock synchronization completed successfully.", "total_new_stocks": len(new_stocks)},
                status=status.HTTP_200_OK,
            )
        except Exception as e:
            logger.error(f"Error during stock synchronization via API: {e}")
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def historical_data_synchronization(self, request):
        try:
            # 1. Get the full list of tickers
            tickers_list = Stock.objects.values_list('ticker', flat=True)
            if not tickers_list:
                return Response({"message": "No tickers found in the database."},
                                status=status.HTTP_404_NOT_FOUND)

            # Use "now" as our end date
            end_date = datetime.now(timezone.utc)

            chunk_size = 50
            all_failed_tickers = []

            for chunk in chunk_list(tickers_list, chunk_size=chunk_size):

                # Get last known dates from DB
                last_dates = (HistoricalData.objects
                              .filter(stock__ticker__in=chunk)
                              .values('stock__ticker')
                              .annotate(max_date=Max('datetime')))

                # Build Ticker -> Last date map
                ticker_last_date_map = {item['stock__ticker']: item['max_date'] for item in last_dates}

                # Figure out the earliest start date for this chunk
                earliest_start_date = None

                for t in chunk:
                    last_date = ticker_last_date_map.get(t)
                    if last_date is not None and last_date.tzinfo is None:
                        last_date = last_date.replace(tzinfo=timezone.utc)

                    if last_date is not None:
                        needed_start = last_date + timedelta(days=1)
                    else:
                        # No data => fetch 5 years
                        needed_start = end_date - timedelta(days=5 * 365)

                    if earliest_start_date is None or needed_start < earliest_start_date:
                        earliest_start_date = needed_start

                # If nothing to do
                if earliest_start_date is None:
                    continue

                # IMPORTANT: Avoid a "start >= end" scenario
                if earliest_start_date >= end_date:
                    logger.info(
                        f"Skipping chunk because earliest_start_date={earliest_start_date} >= end_date={end_date}"
                    )
                    continue

                # --- DOWNLOAD ---
                logger.info(f"Downloading chunk of size {len(chunk)} from {earliest_start_date} to {end_date}")
                t0 = time.time()
                data = yf.download(
                    tickers=chunk,
                    start=earliest_start_date,
                    end=end_date,
                    interval='1d',
                    group_by='ticker',
                    threads=False,
                    progress=False
                )
                download_time = time.time() - t0

                # --- STORE ---
                if data is not None and not data.empty:
                    t1 = time.time()
                    store_historical_data(data)
                    store_time = time.time() - t1

                    logger.info(f"Chunk done: Download took {download_time:.2f}s, Store took {store_time:.2f}s.")
                else:
                    logger.warning(f"Failed or empty chunk for tickers: {chunk}")

                # --- CLEAN UP ---
                del data
                gc.collect()

            if all_failed_tickers:
                logger.warning(f"Some tickers failed: {all_failed_tickers}")

            return Response({"message": "Historical data stored/updated successfully."},
                            status=status.HTTP_200_OK)

        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def fundamental_data_synchronization(self, request):
        try:
            update_stock_market_cap()
            # update_stock_eps_revenue()
            return Response({"message": "Fundamental data stored/updated successfully."}, status=status.HTTP_200_OK)

        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def calculated_metrics_synchronization(self, request):
        try:
            calculate_and_store_metrics()
            calculate_investo_rating_for_all_stocks()
            calculate_earning_rating_for_all_stocks()
            return Response({"message": "Calculated metrics stored/updated successfully."}, status=status.HTTP_200_OK)

        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        
    def screener_data_synchronization(self, request):
        try:
            schedule_screener_jobs()
            return Response({"message": "Screener data stored/updated successfully."}, status=status.HTTP_200_OK)

        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class HistoricalDataViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]
    def get_historical_data(self, request):
        # Authenticate and get tokens
        auth_token, feed_token = login()

        action = request.GET.get('action')
        if action == 'calculate_magic_number':
            return self.magic_number_response(request)
        else:
            return self.historical_data_response(request)

    def magic_number_response(self, request):
        result = calculate_magic_number_for_tickers(nifty_200)
        return JsonResponse(result, safe=False)

    def historical_data_response(self, request):
        thirty_days_ago = datetime.now() - timedelta(days=900)
        from_date = thirty_days_ago.strftime("%Y-%m-%d %H:%M")
        to_date = datetime.now().strftime("%Y-%m-%d %H:%M")

        # Get parameters from request
        exchange = request.GET.get('exchange', 'NSE')  # Default is NSE
        token = request.GET.get('token', 1333)  # Default is 1333
        timeperiod = request.GET.get('timeperiod', 'ONE_DAY')  # Default is ONE_MINUTE

        # Fetch historical data
        df = historical_data(exchange, token, from_date, to_date, timeperiod)
        # Convert DataFrame to JSON
        json_output = df.reset_index().to_json(orient='records', date_format='iso')  # ISO format for date

        if not json_output:
            return JsonResponse({'error': 'Failed to fetch historical data'}, status=500)

        # Parse JSON output
        data = json.loads(json_output)

        # Process data to get day-wise high, low, close, and calculate change %
        daily_data = {}
        for entry in data:
            date = entry['DateTime'].split('T')[0]  # Extract date
            open_price = entry['Open']
            high_price = entry['High']
            low_price = entry['Low']
            close_price = entry['Close']
            volume = entry['Volume']

            if date not in daily_data:
                daily_data[date] = {
                    'Date': date,
                    'Open': open_price,
                    'High': high_price,
                    'Low': low_price,
                    'Close': close_price,
                    'Volume': volume,
                    'PTD_Close': None,
                    'Change': None  # Initialize Change% to None
                }
            else:
                daily_data[date]['High'] = max(daily_data[date]['High'], high_price)
                daily_data[date]['Low'] = min(daily_data[date]['Low'], low_price)
                daily_data[date]['Close'] = close_price
                daily_data[date]['Volume'] += volume

        # Calculate PTD (Previous Day Close) and Change %
        previous_day_close = None
        for date in sorted(daily_data.keys()):
            if previous_day_close is not None:
                daily_data[date]['PTD_Close'] = previous_day_close

                # Calculate Change % and update the entry
                if previous_day_close > 0:  # Avoid division by zero
                    daily_data[date]['Change'] = ((daily_data[date][
                                                       'Close'] - previous_day_close) / previous_day_close) * 100
                else:
                    daily_data[date]['Change'] = None  # or set to 0 if appropriate

            previous_day_close = daily_data[date]['Close']

        # Convert daily_data back to list
        result = list(daily_data.values())

        return JsonResponse(result, safe=False)


class MarketDataViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]
    def get_nifty_market_data(self, request):
        # Authenticate and get tokens
        auth_token, feed_token = login()

        # Fetch historical data
        json_output = market_data(auth_token)

        if not json_output:
            return JsonResponse({'error': 'Failed to fetch historical data'}, status=500)

        # Parse JSON output
        data = json.loads(json_output)
        return JsonResponse(data, safe=False)


class FundamentalViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]
    def fetch_fundamental_data(self, request):
        ticker = request.GET.get('symbol')
        stock = yf.Ticker(ticker)

        # Fetch general info
        info = stock.info

        # Fetch financials (income statement)
        financials = stock.financials
        # Fetch balance sheet
        balance_sheet = stock.balance_sheet

        # Extract data and store in a dictionary
        stock_data = {}

        # Last Traded Price (LTP)
        stock_data['LTP'] = info.get('previousClose')

        # PE ratio
        stock_data['PE'] = info.get('trailingPE')  # Trailing PE

        # Debt to Equity ratio
        # total_debt = balance_sheet.loc['Total Debt'][0] if 'Total Debt' in balance_sheet.index else None
        # total_equity = balance_sheet.loc['Stockholders Equity'][0] if 'Stockholders Equity' in balance_sheet.index else None
        # stock_data['Debt to Equity'] = total_debt / total_equity if total_debt and total_equity else None
        stock_data['Debt to Equity'] = info.get("debtToEquity")

        # Earnings Per Share (EPS)
        stock_data['EPS'] = info.get('trailingEps')  # Trailing EPS

        # Book Value Per Share (BVPS)
        stock_data['BVPS'] = info.get('bookValue')  # Book Value per share

        # Net Profit (most recent)
        net_income = financials.loc['Net Income'][0] if 'Net Income' in financials.index else None
        stock_data['Net Profit'] = net_income

        # Dividend Per Share (DPS)
        stock_data['DPS'] = info.get('dividendRate')  # DPS based on annual dividend

        # Net Profit Margin (NPM)
        total_revenue = financials.loc['Total Revenue'][0] if 'Total Revenue' in financials.index else None
        stock_data['NPM'] = (net_income / total_revenue) * 100 if net_income and total_revenue else None

        # Return on Equity (ROE)
        # stock_data['ROE'] = info.get('returnOnEquity') * 100 if info.get('returnOnEquity') else None

        return JsonResponse(stock_data, safe=False)


class TopGainersLosersViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]
    def fetch_top_gainers_and_losers(self, request):
        auth_token, feed_token = login()
        data = market_data(auth_token)
        stocks = json.loads(data)['data']['fetched']

        sorted_stocks = sorted(stocks, key=lambda x: x['percentChange'], reverse=True)

        top_gainers = sorted_stocks[:20]
        top_losers = sorted_stocks[-20:]

        return JsonResponse({
            "top_gainers": top_gainers,
            "top_losers": top_losers
        }, status=200)


# class StockReportsViewSet(viewsets.ViewSet):
#     def thirty_day_report(self, request):
#         auth_token, feed_token = login()
#         result = get_top_momentum_stocks(30)
#         print(f"30 day report: {result}")
#         return JsonResponse({
#             "30_day_report": result
#         }, status=200)
#
#     def ninety_day_report(self, request):
#         # auth_token, feed_token = login()
#         result = get_top_momentum_stocks(90)
#         print(f"90 day report: {result}")
#         return JsonResponse({
#             "90_day_report": result
#         }, status=200)


# class BreakoutViewSet(viewsets.ViewSet):
#     def weekly_breakout(self, request):
#         # auth_token, feed_token = login()
#         selected_stocks = get_tickers_meeting_criteria()
#         print(f"selected_stocks: {selected_stocks}")
#         return JsonResponse({
#             "weekly_breakout_symbols": selected_stocks
#         }, status=200)


class BreakoutViewSet(viewsets.ViewSet):
    def weekly_breakout(self, request):
        permission_classes = [IsAuthenticated]
        # Subquery to get the latest entry per symbol
        latest_entries_subquery = TickerCriteriaData.objects.filter(
            symbol=OuterRef('symbol')
        ).order_by('-timestamp').values('id')[:1]

        # Queryset of latest TickerCriteriaData entries
        queryset = TickerCriteriaData.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        data_list = list(queryset)

        # Extract all symbols to fetch market_cap
        symbols = [item.symbol for item in data_list]

        # Fetch all Stock instances for these symbols
        market_cap_subquery = StockFundamentalsData.objects.filter(
            stock=OuterRef('pk'),
            metric_name="market_cap"  # Assuming "key" is the field to specify "market_cap"
        ).values('value')[:1]

        # Annotate stocks with market_cap from StockFundamentals
        stocks = Stock.objects.filter(ticker__in=symbols).annotate(
            market_cap=Coalesce(
                Subquery(market_cap_subquery, output_field=DecimalField(max_digits=40, decimal_places=2)),
                Decimal('0')  # Default value is Decimal('0')
            )
        ).values('ticker', 'market_cap')

        # Create a mapping from symbol to market_cap
        market_cap_map = {stock['ticker']: float(stock['market_cap']) for stock in stocks}

        # Sort data_list by pct_change descending
        data_list.sort(key=lambda x: x.pct_change, reverse=True)


        for item in data_list:
            try:
                price_rating_obj = CalculatedMetrics.objects.filter(
                    stock__symbol=item.symbol,
                    key='price_rating'
                ).first()
                if price_rating_obj:
                    item.price_rating = float(price_rating_obj.value)
                else:
                    item.price_rating = None
            except CalculatedMetrics.DoesNotExist:
                item.price_rating = None

        response_data = []
        for item in data_list:
            data_dict = {
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'price_rating': item.price_rating,
                'market_cap': market_cap_map.get(item.symbol, None),  # Added market_cap
                'timestamp': item.timestamp,
            }
            response_data.append(data_dict)

        return Response({"data": response_data})


class StockReportsViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]

    def thirty_day_report(self, request):
        return self._momentum_report(request, period='30_days')

    def ninety_day_report(self, request):
        return self._momentum_report(request, period='90_days')

    def _momentum_report(self, request, period):

        # 1) Find the *latest* timestamp in MomentumData for this period
        latest_ts = MomentumData.objects.filter(period=period).aggregate(
            max_ts=Max('timestamp')
        )['max_ts']
        if not latest_ts:
            # No data for this period
            return Response({"data": []})

        # We'll only return rows from the *date* of latest_ts
        latest_date = latest_ts.date()

        # 2) Build a subquery:
        #    For each symbol, pick the row with timestamp__date == latest_date
        #    and the highest timestamp (the actual last row).
        latest_entries_subquery = MomentumData.objects.filter(
            symbol=OuterRef('symbol'),
            period=period,
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Filter the main queryset by these subquery IDs
        queryset = MomentumData.objects.filter(
            id__in=Subquery(latest_entries_subquery),
            period=period
        )

        data_list = list(queryset)
        if not data_list:
            # Possibly no rows match the final date (should not happen if above logic is correct)
            return Response({"data": []})

        # 4) Build a stock->market_cap map from Stock + StockFundamentalsData
        # symbols = [item.symbol for item in data_list]
        # stocks = Stock.objects.filter(ticker__in=symbols)
        #
        # market_cap_subquery = StockFundamentalsData.objects.filter(
        #     stock=OuterRef('pk'),
        #     metric_name="market_cap"
        # ).values('value')[:1]

        # stocks = stocks.annotate(
        #     market_cap=Coalesce(
        #         Subquery(market_cap_subquery, output_field=DecimalField(max_digits=40, decimal_places=2)),
        #         Decimal('0')
        #     )
        # ).values('ticker', 'market_cap')

        # market_cap_map = {stock['ticker']: float(stock['market_cap']) for stock in stocks}

        # 5) Sort data_list by pct_change descending
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 6) Serialize data using MomentumDataSerializer
        serializer = MomentumDataSerializer(data_list, many=True)
        serialized_data = serializer.data

        return Response({"data": serialized_data})


class IPOViewSet(viewsets.ViewSet):
    """
    ViewSet that returns each symbol's last IPO row *on the latest date* in the table.
    """
    permission_classes = [IsAuthenticated]
    def ipo(self, request):

        # 1) Find the latest timestamp in IPO
        latest_ts = IPO.objects.aggregate(max_ts=Max('timestamp'))['max_ts']
        if not latest_ts:
            # Table empty
            return Response({"data": []})

        # Only return rows that match this latest date
        latest_date = latest_ts.date()

        # 2) Subquery: for each symbol, find the latest row *on that date*
        latest_entries_subquery = IPO.objects.filter(
            symbol=OuterRef('symbol'),
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Main queryset
        queryset = IPO.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        data_list = list(queryset)
        if not data_list:
            # Nothing found for that date
            return Response({"data": []})

        # 4) Sort by pct_change descending
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 5) Attach price_rating from CalculatedMetrics (optional)
        for item in data_list:
            try:
                price_rating_obj = CalculatedMetrics.objects.filter(
                    stock__ticker=item.symbol,
                    key='price_rating'
                ).first()
                if price_rating_obj:
                    item.price_rating = float(price_rating_obj.value)
                else:
                    item.price_rating = None

                earning_rating_obj = CalculatedMetrics.objects.filter(
                    stock__ticker=item.symbol,
                    key='earning_rating'
                ).first()
                if earning_rating_obj:
                    item.earning_rating = float(earning_rating_obj.value)
                else:
                    item.earning_rating = None

                investo_rating_obj = CalculatedMetrics.objects.filter(
                    stock__ticker=item.symbol,
                    key='investo_rating'
                ).first()
                if investo_rating_obj:
                    item.price_rating = float(investo_rating_obj.value)
                else:
                    item.investo_rating = None

            except CalculatedMetrics.DoesNotExist:
                item.price_rating = None
                item.earning_rating = None
                item.investo_rating = None

        # 6) Build response
        response_data = []
        for item in data_list:
            data_dict = {
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'price_rating': getattr(item, 'price_rating', None),
                'earning_rating': getattr(item, 'earning_rating', None),
                'investo_rating': getattr(item, 'investo_rating', None),
                'market_cap': float(item.market_cap) if item.market_cap else None,
                'timestamp': item.timestamp,
            }
            response_data.append(data_dict)

        return Response({"data": response_data})


class BigPlayersViewSet(viewsets.ViewSet):
    """
    ViewSet that returns each symbol's last BigPlayers row *on the latest date* in the table.
    """
    permission_classes = [IsAuthenticated]
    def big_players(self, request):

        # 1) Find the latest timestamp in BigPlayers
        latest_ts = BigPlayers.objects.aggregate(max_ts=Max('timestamp'))['max_ts']
        if not latest_ts:
            return Response({"data": []})

        latest_date = latest_ts.date()

        # 2) Subquery for each symbol's latest row on that date
        latest_entries_subquery = BigPlayers.objects.filter(
            symbol=OuterRef('symbol'),
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Main queryset
        queryset = BigPlayers.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        data_list = list(queryset)
        if not data_list:
            return Response({"data": []})

        # 4) Sort by pct_change descending
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 5) Build response
        response_data = []
        for item in data_list:
            data_dict = {
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'performance_change': float(item.performance_change) if item.performance_change is not None else None,
                'performance_pct_change': float(item.performance_pct_change) if item.performance_pct_change is not None else None,
                'price_rating': item.price_rating,
                'earning_rating': item.earning_rating,
                'investo_rating': item.investo_rating,
                'market_cap': item.market_cap,
                'timestamp': item.timestamp,
            }
            response_data.append(data_dict)

        return Response({"data": response_data})


class BreakoutSoonWeeklyViewSet(viewsets.ViewSet):
    """
    ViewSet that returns the *latest date's* BreakoutSoonWeekly records per symbol.
    """
    permission_classes = [IsAuthenticated]
    def breakout_soon_weekly(self, request):


        # 1) Find the latest timestamp in BreakoutSoonWeekly
        latest_ts = BreakoutSoonWeekly.objects.aggregate(max_ts=Max('timestamp'))['max_ts']
        if not latest_ts:
            # Table empty or no rows
            return Response({
                "data": [],
                "message": "No BreakoutSoonWeekly data found (table empty)."
            })

        # Convert to date
        latest_date = latest_ts.date()

        # 2) Subquery: For each symbol, find the latest row whose timestamp__date == latest_date
        latest_entries_subquery = BreakoutSoonWeekly.objects.filter(
            symbol=OuterRef('symbol'),
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Filter the main queryset for those IDs
        queryset = BreakoutSoonWeekly.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        data_list = list(queryset)
        if not data_list:
            return Response({
                "data": [],
                "message": (
                    f"No BreakoutSoonWeekly data found for date={latest_date}."
                )
            })

        # 4) Sort by pct_change descending
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 5) Attach price_rating from CalculatedMetrics
        # for item in data_list:
        #     try:
        #         price_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='price_rating'
        #         ).first()
        #         if price_rating_obj:
        #             item.price_rating = float(price_rating_obj.value)
        #         else:
        #             item.price_rating = None
        #
        #         investo_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='investo_rating'
        #         ).first()
        #         if investo_rating_obj:
        #             item.investo_rating = float(investo_rating_obj.value)
        #         else:
        #             item.investo_rating = None
        #
        #         earning_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='earning_rating'
        #         ).first()
        #         if earning_rating_obj:
        #             item.earning_rating = float(earning_rating_obj.value)
        #         else:
        #             item.earning_rating = None
        #     except CalculatedMetrics.DoesNotExist:
        #         item.price_rating = None
        #         item.earning_rating = None
        #         item.investo_rating = None

        # 6) Build the final response
        response_data = []
        for item in data_list:
            response_data.append({
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'performance_change': float(item.performance_change) if item.performance_change is not None else None,
                'performance_pct_change': float(item.performance_pct_change) if item.performance_pct_change is not None else None,
                'price_rating': item.price_rating,
                'earning_rating': item.earning_rating,
                'investo_rating': item.investo_rating,
                'market_cap': float(item.market_cap) if item.market_cap else None,
                'timestamp': item.timestamp,
            })

        return Response({"data": response_data})


class IPODataViewSet(viewsets.ViewSet):
    """
    ViewSet that returns the *latest date's* IPOData records per symbol.
    """
    permission_classes = [IsAuthenticated]
    def ipo_data(self, request):

        # 1) Find the latest timestamp in IPOData
        latest_ts = IPOData.objects.aggregate(max_ts=Max('timestamp'))['max_ts']
        if not latest_ts:
            # Table empty
            return Response({"data": []})

        latest_date = latest_ts.date()

        # 2) Subquery: rows whose timestamp__date == latest_date
        latest_entries_subquery = IPOData.objects.filter(
            symbol=OuterRef('symbol'),
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Filter main queryset
        queryset = IPOData.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        data_list = list(queryset)
        if not data_list:
            return Response({"data": []})

        # 4) Sort by pct_change descending
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 5) Attach price_rating if available
        # for item in data_list:
        #     try:
        #         price_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='price_rating'
        #         ).first()
        #         if price_rating_obj:
        #             item.price_rating = float(price_rating_obj.value)
        #         else:
        #             item.price_rating = None
        #
        #         earning_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='earning_rating'
        #         ).first()
        #         if earning_rating_obj:
        #             item.earning_rating = float(earning_rating_obj.value)
        #         else:
        #             item.earning_rating = None
        #
        #         investo_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='investo_rating'
        #         ).first()
        #         if investo_rating_obj:
        #             item.investo_rating = float(investo_rating_obj.value)
        #         else:
        #             item.investo_rating = None
        #
        #     except CalculatedMetrics.DoesNotExist:
        #         item.price_rating = None
        #         item.earning_rating = None
        #         item.investo_rating = None

        # 6) Build response
        response_data = []
        for item in data_list:
            response_data.append({
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'performance_change': float(item.performance_change) if item.performance_change is not None else None,
                'performance_pct_change': float(item.performance_pct_change) if item.performance_pct_change is not None else None,
                'price_rating': getattr(item, 'price_rating', None),
                'earning_rating': getattr(item, 'earning_rating', None),
                'investo_rating': getattr(item, 'investo_rating', None),
                'market_cap': float(item.market_cap) if item.market_cap else None,
                'timestamp': item.timestamp,
            })

        return Response({"data": response_data})


class BreakoutSoonDataViewSet(viewsets.ViewSet):
    """
    ViewSet that returns the *latest date's* BreakoutSoonData records per symbol.
    """
    permission_classes = [IsAuthenticated]
    def breakout_soon_data(self, request):

        # 1) Find the latest timestamp in BreakoutSoonData
        latest_ts = BreakoutSoonData.objects.aggregate(max_ts=Max('timestamp'))['max_ts']
        if not latest_ts:
            # Table empty
            return Response({"data": []})

        latest_date = latest_ts.date()

        # 2) Subquery: rows whose timestamp__date == latest_date
        latest_entries_subquery = BreakoutSoonData.objects.filter(
            symbol=OuterRef('symbol'),
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Filter main queryset
        queryset = BreakoutSoonData.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        data_list = list(queryset)
        if not data_list:
            return Response({"data": []})

        # 4) Sort by pct_change descending
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 5) Attach price_rating
        # for item in data_list:
        #     try:
        #         price_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='price_rating'
        #         ).first()
        #         if price_rating_obj:
        #             item.price_rating = float(price_rating_obj.value)
        #         else:
        #             item.price_rating = None
        #
        #         earning_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='earning_rating'
        #         ).first()
        #         if earning_rating_obj:
        #             item.earning_rating = float(earning_rating_obj.value)
        #         else:
        #             item.earning_rating = None
        #
        #         investo_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='investo_rating'
        #         ).first()
        #         if investo_rating_obj:
        #             item.investo_rating = float(investo_rating_obj.value)
        #         else:
        #             item.investo_rating = None
        #     except CalculatedMetrics.DoesNotExist:
        #         item.price_rating = None
        #         item.investo_rating = None
        #         item.earning_rating = None

        # 6) Build response
        response_data = []
        for item in data_list:
            response_data.append({
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'performance_change': float(item.performance_change) if item.performance_change is not None else None,
                'performance_pct_change': float(item.performance_pct_change) if item.performance_pct_change is not None else None,
                'price_rating': getattr(item, 'price_rating', None),
                'earning_rating': getattr(item, 'earning_rating', None),
                'investo_rating': getattr(item, 'investo_rating', None),
                'market_cap': float(item.market_cap) if item.market_cap else None,
                'timestamp': item.timestamp,
            })

        return Response({"data": response_data})


class DailyBreakoutDataViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]
    def breakout_daily_data(self, request):

        # 1) Figure out which is the latest date in the table (date-only, ignoring time)
        latest_ts = DailyBreakoutData.objects.aggregate(max_ts=Max('timestamp'))['max_ts']
        if not latest_ts:
            # Table empty
            return Response({"data": []})

        # We'll use .date() to get just the date portion
        latest_date = latest_ts.date()

        # 2) Build a subquery that, for each symbol, finds the latest row
        #    within the date == latest_date
        latest_entries_subquery = DailyBreakoutData.objects.filter(
            symbol=OuterRef('symbol'),
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Filter the main queryset for these IDs
        queryset = DailyBreakoutData.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        # 4) Convert to list, sorted by pct_change desc
        data_list = list(queryset)
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 5) Attach 'price_rating' from CalculatedMetrics if available
        # for item in data_list:
        #     try:
        #         price_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='price_rating'
        #         ).first()
        #         item.price_rating = float(price_rating_obj.value) if price_rating_obj else None
        #
        #         earning_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='earning_rating'
        #         ).first()
        #         item.earning_rating = float(earning_rating_obj.value) if earning_rating_obj else None
        #
        #         investo_rating_obj = CalculatedMetrics.objects.filter(
        #             stock__ticker=item.symbol,
        #             key='investo_rating'
        #         ).first()
        #         item.investo_rating = float(investo_rating_obj.value) if investo_rating_obj else None
        #     except CalculatedMetrics.DoesNotExist:
        #         item.investo_rating = None
        #         item.price_rating = None
        #         item.earning_rating = None

        # 6) Build final response
        response_data = []
        for item in data_list:
            response_data.append({
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'performance_change': float(item.performance_change) if item.performance_change is not None else None,
                'performance_pct_change': float(item.performance_pct_change) if item.performance_pct_change is not None else None,
                'price_rating': getattr(item, 'price_rating', None),
                'earning_rating': getattr(item, 'earning_rating', None),
                'investo_rating': getattr(item, 'investo_rating', None),
                'market_cap': float(item.market_cap) if item.market_cap else None,
                'timestamp': item.timestamp,
            })

        return Response({"data": response_data})


class MarketTrendDataViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]
    def list_weekly_data(self, request):
        weeks = request.data.get('weeks', 10)

        try:
            weeks = int(weeks)
        except ValueError:
            return Response(
                {"error": "'weeks' must be an integer."},
                status=status.HTTP_400_BAD_REQUEST
            )

        if weeks <= 0:
            return Response(
                {"error": "'weeks' must be a positive integer."},
                status=status.HTTP_400_BAD_REQUEST
            )

        if weeks > 50:
            return Response(
                {"error": "'weeks' cannot exceed 50."},
                status=status.HTTP_400_BAD_REQUEST
            )

        queryset = MarketTrendWeekly.objects.order_by('-monday_date')[:weeks]

        # Reverse them to get oldest->newest
        data_list = list(queryset)
        data_list.reverse()

        response_data = []
        for item in data_list:
            response_data.append({
                "date": item.monday_date.strftime("%d %b %y"),  # e.g. "07 Feb 25"
                "Above20EMA": item.above_ema,
                "Below20EMA": item.below_ema,
            })

        return Response(response_data, status=status.HTTP_200_OK)

    def list_daily_data(self, request):
        days = request.data.get('days', 10)

        try:
            days = int(days)
        except ValueError:
            return Response(
                {"error": "'days' must be an integer."},
                status=status.HTTP_400_BAD_REQUEST
            )

        if days <= 0:
            return Response(
                {"error": "'days' must be a positive integer."},
                status=status.HTTP_400_BAD_REQUEST
            )

        if days > 50:
            return Response(
                {"error": "'days' cannot exceed 50."},
                status=status.HTTP_400_BAD_REQUEST
            )

        queryset = MarketTrendDaily.objects.order_by('-date')[:days]

        data_list = list(queryset)
        data_list.reverse()

        response_data = []
        for item in data_list:
            response_data.append({
                "date": item.date.strftime("%d %b %y"),
                "Above20EMA": item.above_ema,
                "Below20EMA": item.below_ema,
            })

        return Response(response_data, status=status.HTTP_200_OK)


class ReversalDataViewSet(viewsets.ViewSet):

    permission_classes = [IsAuthenticated]

    def list_reversal_data(self, request):
        # 1) Find the latest timestamp in ReversalData
        latest_ts = ReversalData.objects.aggregate(max_ts=Max('timestamp'))['max_ts']
        if not latest_ts:
            # Table empty or no rows
            return Response({
                "data": [],
                "message": "No ReversalData found (table empty)."
            })

        # Convert to date
        latest_date = latest_ts.date()

        # 2) Subquery: For each symbol, find the latest row whose timestamp__date == latest_date
        latest_entries_subquery = ReversalData.objects.filter(
            symbol=OuterRef('symbol'),
            timestamp__date=latest_date
        ).order_by('-timestamp').values('id')[:1]

        # 3) Filter the main queryset for those IDs
        queryset = ReversalData.objects.filter(
            id__in=Subquery(latest_entries_subquery)
        )

        data_list = list(queryset)
        if not data_list:
            return Response({
                "data": [],
                "message": (
                    f"No ReversalData found for date={latest_date}."
                )
            })

        # 4) Sort by pct_change descending (adjust if needed)
        data_list.sort(key=lambda x: x.pct_change)

        # 5) Build the final response
        response_data = []
        for item in data_list:
            response_data.append({
                'id': item.id,
                'symbol': item.symbol,
                'latest_price': float(item.latest_price),
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'performance_change': float(item.performance_change) if item.performance_change is not None else None,
                'performance_pct_change': float(item.performance_pct_change) if item.performance_pct_change is not None else None,
                'five_day_change': float(item.five_day_change) if item.five_day_change is not None else None,
                'five_day_pct_change': float(item.five_day_pct_change) if item.five_day_pct_change is not None else None,
                'price_rating': item.price_rating,
                'earning_rating': item.earning_rating,
                'investo_rating': item.investo_rating,
                'market_cap': float(item.market_cap) if item.market_cap else None,
                'weekly_rsi_14': float(item.weekly_rsi_14) if item.weekly_rsi_14 else None,
                'timestamp': item.timestamp,
            })

        return Response({"data": response_data}, status=status.HTTP_200_OK)


class ThirtyDaySectorDataViewSet(viewsets.ViewSet):

    permission_classes = [IsAuthenticated]

    def list_thirty_day_data(self, request):
        # 1) Find the latest date in the table
        latest_date = ThirtyDaySectorData.objects.aggregate(
            max_date=Max('date')
        )['max_date']
        if not latest_date:
            # Table empty or no rows
            return Response({
                "data": [],
                "message": "No ThirtyDaySectorData rows found (table empty)."
            }, status=status.HTTP_200_OK)

        # 2) Filter the queryset to rows matching that date
        queryset = ThirtyDaySectorData.objects.filter(date=latest_date)

        data_list = list(queryset)
        if not data_list:
            return Response({
                "data": [],
                "message": f"No ThirtyDaySectorData for date={latest_date}."
            }, status=status.HTTP_200_OK)

        # 3) Sort by pct_change descending (you can adjust or remove if needed)
        data_list.sort(key=lambda x: x.pct_change, reverse=True)

        # 4) Build the response
        response_data = []
        for item in data_list:
            response_data.append({
                'id': item.id,
                'date': item.date.isoformat(),       # e.g. "2025-02-10"
                'index_name': item.index_name,
                'change': float(item.change),
                'pct_change': float(item.pct_change),
                'created_at': item.created_at.isoformat()
            })

        return Response({"data": response_data}, status=status.HTTP_200_OK)


class TradeDataViewset(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]

    def process_trade_data(self, request):
        """
        POST JSON Payload:
        {
            "username": "johndoe",  // or "email": "john@example.com"
            "trades": [
                {
                    "scrip_contract": "ABC",
                    "buy_sell": "BUY",
                    "buy_price": 100.5,
                    "sell_price": 0.0,
                    "quantity": 50,
                    "brokerage": 2.0,
                    "gst": 0.36,
                    "sst": 0.25,
                    "sebi_tax": 0.01,
                    "exchange_turnover_charges": 0.5,
                    "stamp_duty": 0.25,
                    "other_charges": 0.1,
                    "ipft_charges": 0.05,
                    "order_type": "LIMIT",
                    "segment": "EQUITY",
                    "exchange": "NSE",
                    "order_id": 1234567890,
                    "trade_id": 987654321,
                    "date": "2025-03-31T10:00:00Z"
                },
                ...
            ]
        }
        """

        # 1) Identify the User
        username = request.data.get("username")
        email = request.data.get("email")

        if not username and not email:
            return Response(
                {"detail": "Please provide either 'username' or 'email'."},
                status=status.HTTP_400_BAD_REQUEST
            )

        if username:
            user = get_object_or_404(User, username=username)
        else:
            user = get_object_or_404(User, email=email)

        # 2) Get the list of incoming trades
        trades_data = request.data.get("trades", [])
        if not trades_data:
            return Response(
                {"detail": "No trade data provided."},
                status=status.HTTP_400_BAD_REQUEST
            )

        # 3) Gather existing trade_id set for this user
        #    We'll skip creating new trades if trade_id already exists for user
        existing_trade_ids = set(
            Trade.objects.filter(user=user).values_list("trade_id", flat=True)
        )

        # 4) Prepare new trades, skipping duplicates by trade_id
        new_trades = []
        # Also track duplicates within the same request
        encountered_ids = set()

        for item in trades_data:
            # If trade_id is missing or invalid, skip it
            if "trade_id" not in item:
                continue

            current_trade_id = int(item["trade_id"])

            # Check if trade_id is already in DB or in the same request
            if current_trade_id in existing_trade_ids or current_trade_id in encountered_ids:
                # Skip this item to avoid IntegrityError
                continue

            # Mark the trade_id so we don't process it again in this payload
            encountered_ids.add(current_trade_id)

            # Parse date if provided; if not valid, skip or set default
            raw_date = item.get("date")
            if raw_date is None:
                # If date is not mandatory, you can skip or set a default
                parsed_date_utc = timezone.now()
            else:
                try:
                    parsed_dt = parse_datetime(raw_date)
                    # Normalize to UTC
                    parsed_date_utc = parsed_dt.astimezone(timezone.utc).replace(microsecond=0)
                except (ValueError, TypeError):
                    # If date parse fails, skip or set default
                    parsed_date_utc = timezone.now()

            # Build the Trade object in memory
            new_trades.append(
                Trade(
                    user=user,
                    scrip_contract=item["scrip_contract"],
                    buy_sell=item["buy_sell"],
                    buy_price=item["buy_price"],
                    sell_price=item["sell_price"],
                    quantity=item["quantity"],
                    brokerage=item["brokerage"],
                    gst=item["gst"],
                    sst=item["sst"],
                    sebi_tax=item["sebi_tax"],
                    exchange_turnover_charges=item["exchange_turnover_charges"],
                    stamp_duty=item["stamp_duty"],
                    other_charges=item["other_charges"],
                    ipft_charges=item["ipft_charges"],
                    order_type=item["order_type"],
                    segment=item["segment"],
                    exchange=item["exchange"],
                    order_id=item["order_id"],
                    trade_id=current_trade_id,
                    date=parsed_date_utc,
                )
            )

        # 5) Bulk create all new trades
        if new_trades:
            Trade.objects.bulk_create(new_trades)

        # 6) Fetch and return ALL trades for this user (existing + newly added)
        all_user_trades = Trade.objects.filter(user=user).order_by("date")
        serializer = TradeSerializer(all_user_trades, many=True)
        return Response(serializer.data, status=status.HTTP_201_CREATED)

    def list_user_trades(self, request):
        """
        POST /api/service/list_user_trades/

        Expects a payload like:
        {
            "username": "johndoe"
            // or "email": "john@example.com"
        }

        Returns all Trade records for that user, ordered by date.
        """
        username = request.data.get("username")
        email = request.data.get("email")

        if not username and not email:
            return Response(
                {"detail": "Please provide either 'username' or 'email'."},
                status=status.HTTP_400_BAD_REQUEST
            )

        try:
            if username:
                user = get_object_or_404(User, username=username)
            else:
                user = get_object_or_404(User, email=email)
        except Exception as err:
            return Response({f"No entries found for the user: {username}"}, status=status.HTTP_200_OK)

        # Fetch trades for this user, order by date
        trades = Trade.objects.filter(user=user).order_by("date")
        serializer = TradeSerializer(trades, many=True)

        return Response(serializer.data, status=status.HTTP_200_OK)


class LedgerViewSet(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]

    def create_or_update_ledger(self, request):
        """
        POST /ledger/create-or-update/

        Sample request body:
        {
            "username": "johndoe",  // or "email": "john@example.com"
            "stock_name": "ABC",
            "status": "OPEN",
            "date": "2025-04-01T10:00:00Z",
            "strategy": "Scalping",
            "mistakes": "No major mistakes"
        }
        """
        # --- 1) Identify User ---
        username = request.data.get("username")
        email = request.data.get("email")
        if not username and not email:
            return Response(
                {"detail": "Please provide either 'username' or 'email'."},
                status=status.HTTP_400_BAD_REQUEST
            )
        if username:
            user = get_object_or_404(User, username=username)
        else:
            user = get_object_or_404(User, email=email)

        # --- 2) Extract the mandatory fields ---
        stock_name = request.data.get("stock_name")
        status_ = request.data.get("status")
        date_str = request.data.get("date")

        if not stock_name or not status_ or not date_str:
            return Response(
                {"detail": "Fields 'stock_name', 'status', and 'date' are required."},
                status=status.HTTP_400_BAD_REQUEST
            )

        # --- 3) Attempt to find existing ledger entry ---
        # Because of unique_together, we check exact combination
        ledger_qs = Ledger.objects.filter(
            user=user,
            stock_name=stock_name,
            status=status_,
            date=date_str
        )

        if ledger_qs.exists():
            # Update existing record
            ledger_instance = ledger_qs.first()
            # Update strategy or mistakes if provided
            strategy = request.data.get("strategy", None)
            mistakes = request.data.get("mistakes", None)
            rs = request.data.get("rs")
            sales = request.data.get("sales")
            eps = request.data.get("eps")

            if strategy is not None:
                ledger_instance.strategy = strategy
            if mistakes is not None:
                ledger_instance.mistakes = mistakes
            if rs is not None:
                ledger_instance.rs = rs
            if eps is not None:
                ledger_instance.eps = eps
            if sales is not None:
                ledger_instance.sales = sales

            # for fld in ('strategy', 'mistakes', 'rs', 'sales', 'eps'):
            #     if fld in request.data:
            #         setattr(ledger_instance, fld, request.data.get(fld))

            ledger_instance.save()
            serializer = LedgerSerializer(ledger_instance)
            return Response(serializer.data, status=status.HTTP_200_OK)
        else:
            # Create new record
            serializer = LedgerSerializer(data=request.data)
            if serializer.is_valid():
                # Force user assignment
                serializer.save(user=user)
                return Response(serializer.data, status=status.HTTP_201_CREATED)
            else:
                return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

    def list_ledger(self, request):
        """
        POST /ledger/list/

        Sample request body:
        {
            "username": "johndoe"  // or "email": "john@example.com"
        }

        Returns: All ledger records for that user
        """
        username = request.data.get("username")
        email = request.data.get("email")

        if not username and not email:
            return Response(
                {"detail": "Please provide either 'username' or 'email'."},
                status=status.HTTP_400_BAD_REQUEST
            )

        if username:
            user = get_object_or_404(User, username=username)
        else:
            user = get_object_or_404(User, email=email)

        # Fetch all ledger entries for the user
        ledgers = Ledger.objects.filter(user=user).order_by("date")
        serializer = LedgerSerializer(ledgers, many=True)
        return Response(serializer.data, status=status.HTTP_200_OK)


class LatestIndicesViewset(viewsets.ViewSet):
    permission_classes = [IsAuthenticated]

    INDEX_MAP = {
        "NIFTY 100": "^CNX100",
        "NIFTY 50":  "^NSEI",
        "NIFTY BANK": "^NSEBANK",
        "SENSEX":    "^BSESN",
    }

    def list(self, request):
        from decimal import Decimal, InvalidOperation
        payload = {}

        for name, ticker in self.INDEX_MAP.items():
            qs = (
                IndexPrice.objects
                .filter(ticker=ticker)
                .order_by("-date")[:2]
            )

            if not qs:
                continue

            current_close = qs[0].close
            previous_close = qs[1].close if len(qs) > 1 else None

            try:
                change = current_close - previous_close if previous_close else Decimal("0")
                change_pct = (change / previous_close * 100) if previous_close else Decimal("0")
            except (InvalidOperation, ZeroDivisionError):
                change = change_pct = Decimal("0")

            data = {
                "current_value":  current_close,
                "change":         change,
                "change_percent": change_pct,
            }

            payload[name] = IndexSnapshotSerializer(data).data

        return Response(payload, status=status.HTTP_200_OK)

# Signup view
@csrf_exempt
def signup(request):
    if request.method == 'POST':
        data = json.loads(request.body)

        username = data.get('username')
        email = data.get('email')
        password = data.get('password')
        expiry_str = data.get('expiry')

        if username and email and password:
            # Create user
            user = User.objects.create_user(
                username=username,
                email=email,
                password=password
            )

            # If the request contains an explicit expiry string, parse it
            if expiry_str:
                from datetime import datetime
                user.expiry = datetime.strptime(expiry_str, '%Y-%m-%d %H:%M:%S')
            else:
                # No expiry given -> use default (from SiteConfig)
                from .models import SiteConfig  # adjust your import as needed
                from django.utils import timezone
                site_config = SiteConfig.objects.first()
                if not site_config:
                    # Fallback if no config is found - default to 365 days
                    user.expiry = timezone.now() + timedelta(days=365)
                else:
                    if int(site_config.default_expiry_days) != 0:
                        user.expiry = timezone.now() + timedelta(days=site_config.default_expiry_days)

            user.save()
            return JsonResponse({"message": "User created successfully!"}, status=201)

        return JsonResponse({"error": "All fields are required"}, status=400)

    return JsonResponse({"error": "Invalid HTTP method. Use POST."}, status=405)

# Login view
@csrf_exempt
def login(request):
    if request.method == 'POST':
        data = json.loads(request.body)
        
        username = data.get('username')
        password = data.get('password')

        # Authenticate the user
        user = authenticate(username=username, password=password)

        if user:
            # Check if expiry is set and if it's expired
            from django.utils import timezone
            if user.expiry and user.expiry < timezone.now():
                return JsonResponse(
                    {"error": "Login failed: account has expired. Contact admin."},
                    status=401
                )

            refresh = RefreshToken.for_user(user)
            access_token = str(refresh.access_token)
            return JsonResponse({
                'access': access_token,
                'refresh': str(refresh)
            }, status=200)
        
        return JsonResponse({"error": "Invalid credentials"}, status=401)

    return JsonResponse({"error": "Invalid HTTP method. Use POST."}, status=405)


def get_index_data_view(request):
    indices = {
        'NIFTY 100': '^CNX100',
        'NIFTY 50': '^NSEI',
        'NIFTY BANK': '^NSEBANK',
        'SENSEX': '^BSESN'
    }

    index_data = {}

    for index_name, ticker in indices.items():
        try:
            stock = yf.Ticker(ticker)
            data = stock.history(period="5d")

            if not data.empty and len(data) > 1:
                current_value = data['Close'].iloc[-1]  # Latest closing price
                previous_close = data['Close'].iloc[-2]  # Previous day's closing price

                change = current_value - previous_close
                change_percent = (change / previous_close) * 100

                index_data[index_name] = {
                    'Current Value': round(current_value, 2),
                    'Change': round(change, 2),
                    'Change (%)': round(change_percent, 2)
                }
            else:
                index_data[index_name] = {"error": "Insufficient data"}

        except Exception as e:
            index_data[index_name] = {"error": str(e)}

    return JsonResponse(index_data, safe=False)


def get_historical_data_minute_wise(request):
    symbol = request.GET.get('symbol', None)

    if not symbol:
        return JsonResponse({'error': 'Stock symbol is required'}, status=400)

    try:
        stock = Stock.objects.get(symbol=symbol)
        ticker_symbol = stock.ticker
        interval = "1m"
        period = "5d"

        data = yf.download(ticker_symbol, interval=interval, period=period)

        formatted_data = []
        previous_close = None
        ist = pytz.timezone('Asia/Kolkata')  # Define IST timezone

        for timestamp, row in data.iterrows():
            # Convert timestamp to IST
            timestamp_utc = timestamp.to_pydatetime()  # Convert to Python datetime
            timestamp_ist = timestamp_utc.astimezone(ist)  # Convert to IST

            open_price = row['Open'].item()
            high_price = row['High'].item()
            low_price = row['Low'].item()
            close_price = row['Close'].item()
            volume = row['Volume'].item()

            change = None
            if previous_close is not None:
                if previous_close > 0:
                    change = ((close_price - previous_close) / previous_close) * 100

            formatted_row = {
                "Date": timestamp_ist.strftime('%Y-%m-%d %H:%M:%S'),  # Convert to IST format
                "Open": open_price,
                "High": high_price,
                "Low": low_price,
                "Close": close_price,
                "Volume": volume,
                "PTD_Close": previous_close,
                "Change": change
            }

            formatted_data.append(formatted_row)
            previous_close = close_price

        return JsonResponse({"data": formatted_data}, safe=False)

    except Stock.DoesNotExist:
        return JsonResponse({'error': 'Stock not found'}, status=404)


def get_historical_data(request):
    symbol = request.GET.get('symbol', None)

    if not symbol:
        return JsonResponse({'error': 'Stock symbol is required'}, status=400)

    # Fetch the stock object based on the symbol
    try:
        stock = Stock.objects.get(symbol=symbol)
    except Stock.DoesNotExist:
        return JsonResponse({'error': 'Stock not found'}, status=404)

    # Fetch historical data for the stock
    historical_data = HistoricalData.objects.filter(stock=stock).order_by('datetime')

    # Initialize variables to store previous day close
    previous_day_close = None

    # Prepare the response data
    data = []
    for entry in historical_data:
        current_data = {
            "Date": entry.datetime.strftime('%Y-%m-%d'),
            "Open": entry.open_price,
            "High": entry.high_price,
            "Low": entry.low_price,
            "Close": entry.close_price,
            "Volume": entry.volume,
            "PTD_Close": previous_day_close,
            "Change": None
        }

        # Calculate Change if PTD_Close is available
        if previous_day_close is not None:
            if previous_day_close > 0:  # Avoid division by zero
                current_data["Change"] = ((entry.close_price - previous_day_close) / previous_day_close) * 100
            else:
                current_data["Change"] = None  # or set to 0 if appropriate

        # Update previous day close for the next iteration
        previous_day_close = entry.close_price

        # Append current data to the response
        data.append(current_data)

    # Return the response as JSON
    return JsonResponse(data, safe=False)


def df_slice_to_json(frame: pd.DataFrame) -> list[dict]:
    f = frame.reset_index()

    # yfinance's index has no name ➜ becomes column "index"; rename it to "Date"
    f.rename(columns={f.columns[0]: "Date"}, inplace=True)

    # Replace NaN/±inf with None so json.dumps() never fails
    f = f.astype(object).where(pd.notnull(f), None)
    f.replace({np.inf: None, -np.inf: None}, inplace=True)

    return f.to_dict(orient="records")


class StockHistoricalDataViewSet(viewsets.ViewSet):
    permission_classes = [AllowAny]
    serializer_class = StockDownloadSerializer

    def create(self, request, *args, **kwargs):
        ser = self.serializer_class(data=request.data)
        ser.is_valid(raise_exception=True)

        tickers = ser.validated_data["tickers"]
        start = ser.validated_data["start_date"]
        end = ser.validated_data["end_date"]

        df = yf.download(
            tickers=tickers,
            start=start,
            end=end,
            interval="1d",
            group_by="ticker",
            threads=False,
            progress=False,
        )

        if df is None or df.empty:
            return Response(status=status.HTTP_204_NO_CONTENT)

        payload: dict[str, list[dict]] = {}

        if len(tickers) == 1:
            payload[tickers[0]] = df_slice_to_json(df)
        else:
            for t in tickers:
                try:
                    payload[t] = df_slice_to_json(df[t])
                except KeyError:
                    payload[t] = []

        return Response({"data": payload}, status=status.HTTP_200_OK)


class MarketCapSyncViewSet(viewsets.ViewSet):
    permission_classes = [AllowAny]

    def create(self, request):
        ser = MarketCapSyncRequestSerializer(data=request.data)
        ser.is_valid(raise_exception=True)

        set_idx = ser.validated_data["set_index"]
        batch_sz = ser.validated_data["batch_size"]

        # run the work
        rows_done = update_stock_market_cap(batch_size=batch_sz,
                                            set_index=set_idx)

        return Response(
            {
                "ok": True,
                "set_index": set_idx,
                "batch_size": batch_sz,
                "rows_done": rows_done,
            },
            status=status.HTTP_200_OK,
        )
