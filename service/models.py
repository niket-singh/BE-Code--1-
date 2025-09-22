from django.db import models
from django.utils import timezone
from django.contrib.auth.models import AbstractUser
from django.conf import settings


class SiteConfig(models.Model):
    default_expiry_days = models.PositiveIntegerField(default=365)

    def __str__(self):
        return f"Site Config (default_expiry_days={self.default_expiry_days})"


class User(AbstractUser):

    expiry = models.DateTimeField(null=True, blank=True)

    def __str__(self):
        return self.username


class Stock(models.Model):
    symbol = models.CharField(max_length=100, unique=True)
    token = models.CharField(max_length=50)
    exchange = models.CharField(max_length=50)
    ticker = models.CharField(max_length=100, default="")

    def __str__(self):
        return self.symbol


class HistoricalData(models.Model):
    PERIOD_CHOICES = [
        ('1d', '1 Day'),
        ('5d', '5 Days'),
        ('1mo', '1 Month'),
        ('3mo', '3 Months'),
        ('6mo', '6 Months'),
        ('1y', '1 Year'),
        ('2y', '2 Years'),
        ('5y', '5 Years'),
        ('10y', '10 Years'),
        ('ytd', 'Year-to-Date'),
        ('max', 'Maximum'),
    ]

    INTERVAL_CHOICES = [
        ('1m', '1 Minute'),
        ('2m', '2 Minutes'),
        ('5m', '5 Minutes'),
        ('15m', '15 Minutes'),
        ('30m', '30 Minutes'),
        ('60m', '1 Hour'),
        ('90m', '1.5 Hours'),
        ('1h', '1 Hour'),
        ('1d', '1 Day'),
        ('5d', '5 Days'),
        ('1wk', '1 Week'),
        ('1mo', '1 Month'),
        ('3mo', '3 Months'),
    ]

    stock = models.ForeignKey(Stock, on_delete=models.CASCADE, related_name='historical_data')
    datetime = models.DateTimeField()
    open_price = models.FloatField()
    high_price = models.FloatField()
    low_price = models.FloatField()
    close_price = models.FloatField()
    volume = models.BigIntegerField()
    period = models.CharField(max_length=20, choices=PERIOD_CHOICES, null=True, blank=True)
    interval = models.CharField(max_length=20, choices=INTERVAL_CHOICES, null=True, blank=True)

    class Meta:
        unique_together = ('stock', 'datetime')
        ordering = ['datetime']
        indexes = [
            models.Index(fields=['stock', 'datetime']),
        ]

    def __str__(self):
        return f"{self.stock.ticker} - {self.datetime}"


class QuarterlyFundamentalData(models.Model):
    stock = models.ForeignKey('Stock', on_delete=models.CASCADE,
                              related_name='quarterly_fundamentals')
    metric_name = models.CharField(max_length=200)

    quarter_end_date = models.DateField()
    fiscal_year = models.PositiveIntegerField()
    fiscal_quarter = models.PositiveSmallIntegerField(
        choices=[
            (1, 'Q1'),
            (2, 'Q2'),
            (3, 'Q3'),
            (4, 'Q4'),
        ]
    )

    value = models.DecimalField(max_digits=40, decimal_places=2,
                                null=True, blank=True)
    is_null = models.BooleanField(default=False)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ('stock', 'metric_name', 'quarter_end_date')
        ordering = ['-quarter_end_date']

    def __str__(self):
        return (f"{self.stock.symbol} - {self.metric_name} "
                f"({self.fiscal_year} Q{self.fiscal_quarter}): {self.value}")

    def save(self, *args, **kwargs):

        if not self.fiscal_year or not self.fiscal_quarter:
            date = self.quarter_end_date
            self.fiscal_year = date.year
            self.fiscal_quarter = (date.month - 1) // 3 + 1

        super().save(*args, **kwargs)


class CalculatedMetrics(models.Model):
    stock = models.ForeignKey(Stock, on_delete=models.CASCADE, related_name='calculated_metrics')
    key = models.CharField(max_length=100)
    value = models.DecimalField(max_digits=40, decimal_places=2)

    class Meta:
        unique_together = ('stock', 'key')

    def __str__(self):
        return f"{self.stock.symbol} - {self.key}: {self.value}"


class MomentumData(models.Model):
    PERIOD_CHOICES = (
        ('30_days', '30 Days'),
        ('90_days', '90 Days'),
    )

    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    performance_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    period = models.CharField(max_length=10, choices=PERIOD_CHOICES)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)
    price_rating = models.IntegerField(null=True, blank=True)
    earning_rating = models.IntegerField(null=True, blank=True)
    investo_rating = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol', 'period']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.period} - {self.timestamp}"


class TickerCriteriaData(models.Model):
    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    market_cap = models.BigIntegerField(null=True, blank=True)
    # price_rating = models.DecimalField(max_digits=5, decimal_places=2, default=0.0)
    timestamp = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.timestamp}"

class IPO(models.Model):
    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.timestamp}"

class BigPlayers(models.Model):
    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    performance_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)
    price_rating = models.IntegerField(null=True, blank=True)
    earning_rating = models.IntegerField(null=True, blank=True)
    investo_rating = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.timestamp}"


class BreakoutSoonWeekly(models.Model):
    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    performance_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)
    price_rating = models.IntegerField(null=True, blank=True)
    earning_rating = models.IntegerField(null=True, blank=True)
    investo_rating = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.timestamp}"


class IPOData(models.Model):
    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    performance_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)
    price_rating = models.IntegerField(null=True, blank=True)
    earning_rating = models.IntegerField(null=True, blank=True)
    investo_rating = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.timestamp}"


class BreakoutSoonData(models.Model):
    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    performance_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)
    price_rating = models.IntegerField(null=True, blank=True)
    earning_rating = models.IntegerField(null=True, blank=True)
    investo_rating = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.timestamp}"


class DailyBreakoutData(models.Model):
    symbol = models.CharField(max_length=20)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    performance_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)
    price_rating = models.IntegerField(null=True, blank=True)
    earning_rating = models.IntegerField(null=True, blank=True)
    investo_rating = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [
            models.Index(fields=['symbol']),
        ]

    def __str__(self):
        return f"{self.symbol} - {self.timestamp}"

class StockFundamentalsData(models.Model):
    stock = models.ForeignKey('Stock', on_delete=models.CASCADE, related_name='fundamentals')
    metric_name = models.CharField(max_length=200)
    date = models.DateField(null=True, blank=True)
    value = models.DecimalField(max_digits=40, decimal_places=2, null=True, blank=True)
    is_null = models.BooleanField(default=False)

    class Meta:
        unique_together = ('stock', 'metric_name', 'date')

    def __str__(self):
        return f"{self.stock.symbol} - {self.metric_name} ({self.date}): {self.value}"


class ScreenerJobLog(models.Model):
    job_name = models.CharField(max_length=255)
    status = models.CharField(max_length=50)
    start_time = models.DateTimeField(auto_now_add=True)
    end_time = models.DateTimeField(null=True, blank=True)
    time_taken_seconds = models.FloatField(null=True, blank=True)
    error_message = models.TextField(null=True, blank=True)

    def __str__(self):
        return f"{self.job_name} - {self.status}"


class MarketTrendWeekly(models.Model):

    monday_date = models.DateField(unique=True)
    above_ema = models.PositiveIntegerField()
    below_ema = models.PositiveIntegerField()
    sync_date = models.DateTimeField(default=timezone.now, editable=False)

    def __str__(self):
        return f"{self.monday_date} => Above: {self.above_ema}, Below: {self.below_ema}"


class MarketTrendDaily(models.Model):

    date = models.DateField(unique=True)
    above_ema = models.PositiveIntegerField()
    below_ema = models.PositiveIntegerField()
    sync_date = models.DateTimeField(default=timezone.now, editable=False)

    def __str__(self):
        return f"{self.date} => Above:{self.above_ema}, Below:{self.below_ema}"


class ReversalData(models.Model):
    symbol = models.CharField(max_length=20)
    weekly_rsi_14 = models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    latest_price = models.DecimalField(max_digits=20, decimal_places=4)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    five_day_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    five_day_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    performance_pct_change = models.DecimalField(max_digits=20, decimal_places=4, null=True, blank=True)
    market_cap = models.BigIntegerField(null=True, blank=True)
    timestamp = models.DateTimeField(auto_now_add=True)
    price_rating = models.IntegerField(null=True, blank=True)
    earning_rating = models.IntegerField(null=True, blank=True)
    investo_rating = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        indexes = [models.Index(fields=['symbol'])]

    def __str__(self):
        return f"{self.symbol} - RSI={self.weekly_rsi_14} - {self.timestamp}"


class ThirtyDaySectorData(models.Model):

    date = models.DateField()
    index_name = models.CharField(max_length=50)
    change = models.DecimalField(max_digits=20, decimal_places=4)
    pct_change = models.DecimalField(max_digits=20, decimal_places=4)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-created_at']
        indexes = [
            models.Index(fields=['index_name', 'date']),
        ]
        unique_together = ('date', 'index_name')  # ensure one record per index per date

    def __str__(self):
        return f"{self.index_name} ({self.date}): {self.pct_change}%"


class Trade(models.Model):
    BUY_SELL_CHOICES = (
        ('BUY', 'Buy'),
        ('SELL', 'Sell'),
    )

    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)

    scrip_contract = models.CharField(max_length=100)
    buy_sell = models.CharField(
        max_length=4,
        choices=BUY_SELL_CHOICES
    )
    buy_price = models.FloatField()
    sell_price = models.FloatField()
    quantity = models.PositiveIntegerField()
    brokerage = models.FloatField()
    gst = models.FloatField()
    sst = models.FloatField()
    sebi_tax = models.FloatField()
    exchange_turnover_charges = models.FloatField()
    stamp_duty = models.FloatField()
    other_charges = models.FloatField()
    ipft_charges = models.FloatField()
    order_type = models.CharField(max_length=50)
    segment = models.CharField(max_length=50)
    exchange = models.CharField(max_length=50)
    order_id = models.BigIntegerField()
    trade_id = models.BigIntegerField()
    date = models.DateTimeField()

    class Meta:
        unique_together = ('user', 'trade_id')

    def __str__(self):
        return f"{self.user.username} | {self.scrip_contract} | {self.trade_id}"


class Ledger(models.Model):
    STATUS_CHOICES = (
        ('OPEN', 'Open'),
        ('CLOSE', 'Close'),
    )

    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)

    stock_name = models.CharField(max_length=150)
    status = models.CharField(max_length=5, choices=STATUS_CHOICES)
    date = models.DateTimeField()

    # Optional fields
    strategy = models.CharField(max_length=70, null=True, blank=True)
    mistakes = models.TextField(null=True, blank=True)

    rs = models.CharField(max_length=300, null=True, blank=True)
    sales = models.CharField(max_length=300, null=True, blank=True)
    eps = models.CharField(max_length=300, null=True, blank=True)

    class Meta:
        # Make (user, stock_name, status, date) effectively a "composite key"
        unique_together = ('user', 'stock_name', 'status', 'date')

    def __str__(self):
        return f"{self.user.username} | {self.stock_name} | {self.status} | {self.date}"


class IndexPrice(models.Model):

    NIFTY_50 = "^NSEI"
    SENSEX = "^BSESN"
    NIFTY_BANK = "^NSEBANK"
    NIFTY_100 = "^CNX100"

    TICKER_CHOICES = [
        (NIFTY_50,   "Nifty 50"),
        (SENSEX,     "Sensex"),
        (NIFTY_BANK, "Nifty Bank"),
        (NIFTY_100,  "Nifty 100"),
    ]

    ticker = models.CharField(max_length=10, choices=TICKER_CHOICES)
    date = models.DateField()
    open = models.DecimalField(max_digits=12, decimal_places=2)
    high = models.DecimalField(max_digits=12, decimal_places=2)
    low = models.DecimalField(max_digits=12, decimal_places=2)
    close = models.DecimalField(max_digits=12, decimal_places=2)
    volume = models.BigIntegerField()

    class Meta:
        unique_together = ("ticker", "date")
        ordering = ["-date", "ticker"]

    def __str__(self):
        return f"{self.ticker} {self.date} {self.close}"
