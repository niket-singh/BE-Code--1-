from django.urls import path

from service.views import BigPlayersViewSet, HistoricalDataViewSet, IPOViewSet, MarketDataViewSet, FundamentalViewSet, \
    TopGainersLosersViewSet, \
    BreakoutViewSet, StockReportsViewSet, DataSyncViewSet, login, signup, BreakoutSoonWeeklyViewSet, IPODataViewSet, \
    BreakoutSoonDataViewSet, SchedulerViewset, DailyBreakoutDataViewSet, MarketTrendDataViewSet, ReversalDataViewSet, \
    ThirtyDaySectorDataViewSet, TradeDataViewset, LedgerViewSet, get_historical_data, get_historical_data_minute_wise, \
    get_index_data_view, LatestIndicesViewset, StockHistoricalDataViewSet, MarketCapSyncViewSet

urlpatterns = [
    path('synchronize-stocks/', DataSyncViewSet.as_view({"get": "stock_synchronization"}), name='stock_synchronization'),
    # path('synchronize-historical-data/', DataSyncViewSet.as_view({"get": "historical_data_synchronization"}), name='historical_data_synchronization'),
    path('synchronize-fundamental-data/', DataSyncViewSet.as_view({"get": "fundamental_data_synchronization"}), name='fundamental_data_synchronization'),
    path('synchronize-calculated-metrics/', DataSyncViewSet.as_view({"get": "calculated_metrics_synchronization"}), name='calculated_metrics_synchronization'),
    path('synchronize-screeners/', DataSyncViewSet.as_view({"get": "screener_data_synchronization"}), name='screener_data_synchronization'),
    path('historical-data/', HistoricalDataViewSet.as_view({"get": "get_historical_data"}), name='get_historical_data'),
    path('market-data/', MarketDataViewSet.as_view({"get": "get_nifty_market_data"}), name="get_nifty_market_data"),
    path('fundamental-data/', FundamentalViewSet.as_view({"get": "fetch_fundamental_data"}), name="fetch_fundamental_data"),
    path('top-gainers-losers/', TopGainersLosersViewSet.as_view({"get": "fetch_top_gainers_and_losers"}), name="fetch_top_gainers_and_losers"),
    path('breakout/weekly-breakout/', BreakoutViewSet.as_view({"get": "weekly_breakout"}), name="weekly_breakout"),
    path('report/30-day-report/', StockReportsViewSet.as_view({"get": "thirty_day_report"}), name="thirty_day_report"), #✅
    path('report/90-day-report/', StockReportsViewSet.as_view({"get": "ninety_day_report"}), name="ninety_day_report"), #✅
    path('ipo/', IPOViewSet.as_view({"get": "ipo"}), name="ipo"),
    path('big-players/', BigPlayersViewSet.as_view({"get": "big_players"}), name="big_players"), #✅
    path('breakout-soon-weekly/', BreakoutSoonWeeklyViewSet.as_view({"get": "breakout_soon_weekly"}), name="breakout_soon_weekly"),  #✅ # Latest weekly breakout screener API
    path('ipo-data/', IPODataViewSet.as_view({"get": "ipo_data"}), name="ipo_data"),   # Latest IPO screener API  #✅
    path('breakout-daily-data/', DailyBreakoutDataViewSet.as_view({"get": "breakout_daily_data"}), name="breakout_daily_data"), #✅
    path('breakout-soon-data/', BreakoutSoonDataViewSet.as_view({"get": "breakout_soon_data"}), name="breakout_soon_data"), #✅
    path('market-trend-weekly/', MarketTrendDataViewSet.as_view({'post': 'list_weekly_data'}), name='market-trend-weekly'), #✅
    path('market-trend-daily/', MarketTrendDataViewSet.as_view({'post': 'list_daily_data'}), name='market-trend-daily'), #✅
    path('reversal-data/', ReversalDataViewSet.as_view({'get': 'list_reversal_data'}), name='list_reversal_data'), #✅
    path('thirty-day-sector/', ThirtyDaySectorDataViewSet.as_view({'get': 'list_thirty_day_data'}), name='list_thirty_day_data'), #✅
    path('process-trade-data/', TradeDataViewset.as_view({'post': 'process_trade_data'}), name='process_trade_data'), #✅
    path('list-user-trades/', TradeDataViewset.as_view({'post': 'list_user_trades'}), name='list_user_trades'), #✅
    path('save-ledger-data/', LedgerViewSet.as_view({'post': 'create_or_update_ledger'}), name='create_or_update_ledger'), #✅
    path('fetch-ledger-data/', LedgerViewSet.as_view({'post': 'list_ledger'}), name='list_ledger'), #✅
    path('start-scheduler-jobs/', SchedulerViewset.as_view({"get": "start_scheduler"}), name="start_scheduler"),
    path("get-historical-data/", get_historical_data, name="get_historical_data"),
    path("get-historical-data-minute-wise/", get_historical_data_minute_wise, name="get_historical_data_minute_wise"),
    path('get-index-data/', get_index_data_view, name='get-index-data'),
    path('signup/', signup, name='signup'),
    path('login/', login, name='login'),
    path("indices-data/", LatestIndicesViewset.as_view({'get': 'list'}), name="indices-latest"),
    path("synchronize-historical-data/", StockHistoricalDataViewSet.as_view({'post': 'create'}), name="stock-historical-data"),
    path("market-cap-sync/", MarketCapSyncViewSet.as_view({'post': 'create'}), name="market-cap-data"),
]
