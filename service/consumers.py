import asyncio
import logging
import json
import threading
import time
from channels.generic.websocket import AsyncWebsocketConsumer
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2
import pyotp
# from django.core.cache import cache
from logzero import logger
from service.constants import TOKEN, PWD, APP_USER, API_KEY
from service.utils import get_index_info, get_nse_stocks


logger = logging.getLogger(__name__)


class NSEConsumer(AsyncWebsocketConsumer):

    async def connect(self):
        await self.accept()
        logger.info("WebSocket connection established for all NSE data")
        self.auth_token, self.feed_token = self.login()
        self.nse_stocks = await get_nse_stocks()
        self.index_info = get_index_info()

        # Initialize analysis variables
        self.message_count = 0
        self.unique_tokens = set()
        self.lock = threading.Lock()
        self.start_time = time.time()

        # Store the main event loop
        self.main_event_loop = asyncio.get_event_loop()

        threading.Thread(target=self.initialize_websocket).start()

    async def disconnect(self, close_code):
        logger.info(f"WebSocket connection closed: {close_code}")
        for sws in self.sws_instances:
            sws.close_connection()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json['message']
        logger.info(f"Received message from WebSocket client: {message}")

    def login(self):
        obj = SmartConnect(api_key=API_KEY)
        data = obj.generateSession(APP_USER, PWD, pyotp.TOTP(TOKEN).now())
        refreshToken = data['data']['refreshToken']
        auth_token = data['data']['jwtToken']
        feed_token = obj.getfeedToken()
        return auth_token, feed_token

    def initialize_websocket(self):
        correlation_id = "NSE"
        action = 1
        mode = 2

        nse_tokens = self.nse_stocks['token'].tolist()
        index_tokens = ["99926000", "99926009", "99926011"]
        total_tokens = nse_tokens + index_tokens
        token_sublists = list(self.split_list(total_tokens, 900))

        self.websocket_threads = []
        self.sws_instances = []

        logger.info(f"Total tokens to subscribe: {len(total_tokens)}")
        logger.info(f"Number of WebSocket connections to create: {len(token_sublists)}")

        for i, tokens in enumerate(token_sublists):
            token_list = [
                {"exchangeType": 1, "tokens": tokens},
                {"exchangeType": 3, "tokens": ["99919000"]}
            ]

            sws = SmartWebSocketV2(self.auth_token, API_KEY, APP_USER, self.feed_token, max_retry_attempt=5)

            def create_handlers(sws_instance, idx, token_list):
                correlation_id_i = correlation_id + str(idx)

                def on_data(wsapp, message):
                    try:
                        with self.lock:
                            self.message_count += 1
                            token = message['token']
                            self.unique_tokens.add(token)
                            elapsed_time = time.time() - self.start_time
                            messages_per_second = self.message_count / elapsed_time
                        logger.info(f"Received data for token: {token}")
                        logger.info(f"Unique stocks received: {len(self.unique_tokens)}")

                        if token in self.nse_stocks['token'].values:
                            stock_info = self.nse_stocks[self.nse_stocks['token'] == token].iloc[0]
                            name = stock_info['symbol']
                            symbol = stock_info['symbol']
                            data_type = 'Stock'
                        else:
                            index_details = self.index_info.get(token, {})
                            name = index_details.get('name', 'Unknown')
                            symbol = index_details.get('symbol', 'Unknown')
                            data_type = 'Index'

                        # ltp_key = f'ltp:{str(token)}'
                        last_traded_price = message['last_traded_price'] / 100
                        # cache.set(ltp_key, last_traded_price, timeout=None)
                        closed_price = message['closed_price'] / 100
                        volume = message['volume_trade_for_the_day']
                        total_buy_quantity = message['total_buy_quantity']
                        total_sell_quantity = message['total_sell_quantity']

                        change = last_traded_price - closed_price
                        change_percentage = (change / closed_price) * 100 if closed_price != 0 else 0

                        formatted_data = {
                            'Type': data_type,
                            'symbolToken': token,
                            'Name': name,
                            'Symbol': symbol,
                            'LTP': f"{last_traded_price:.2f}",
                            'Change %': f"{change_percentage:.2f}%",
                            'Change': f"{change:.2f}",
                            'Volume': volume,
                            'Buy Quantity': total_buy_quantity,
                            'Sell Quantity': total_sell_quantity
                        }

                        logger.debug(f"Formatted data: {formatted_data}")

                        # Schedule the send coroutine in the main event loop
                        asyncio.run_coroutine_threadsafe(
                            self.send(json.dumps(formatted_data)),
                            self.main_event_loop
                        )
                    except Exception as e:
                        logger.error(f"Error processing message: {e}")

                def on_open(wsapp):
                    logger.info(f"WebSocket {idx + 1}/{len(token_sublists)} opened for tokens")
                    sws_instance.subscribe(correlation_id_i, mode, token_list)

                def on_error(wsapp, error):
                    logger.error(f"WebSocket {idx + 1} error: {error}")

                def on_close(wsapp, close_status_code=None, close_msg=None):
                    logger.info(f"WebSocket {idx + 1} closed with status {close_status_code} and message {close_msg}")

                return on_data, on_open, on_error, on_close

            on_data, on_open, on_error, on_close = create_handlers(sws, i, token_list)

            sws.on_open = on_open
            sws.on_data = on_data
            sws.on_error = on_error
            sws.on_close = on_close

            self.sws_instances.append(sws)

            # Start the websocket in a new thread
            thread = threading.Thread(target=sws.connect)
            thread.start()
            self.websocket_threads.append(thread)

    def split_list(self, lst, n):
        for i in range(0, len(lst), n):
            yield lst[i:i + n]
