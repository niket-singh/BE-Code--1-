from django.contrib import admin
from django_apscheduler.models import DjangoJob, DjangoJobExecution
from django.contrib import admin
from django.contrib.auth.admin import UserAdmin
from .forms import UserCreateForm, UserUpdateForm
from .models import BigPlayers, Stock, HistoricalData, StockFundamentalsData, CalculatedMetrics, MomentumData, \
    TickerCriteriaData, IPO, BreakoutSoonWeekly, IPOData, User, SiteConfig, BreakoutSoonData, DailyBreakoutData, \
    ScreenerJobLog, ThirtyDaySectorData, ReversalData, MarketTrendDaily, MarketTrendWeekly, QuarterlyFundamentalData, IndexPrice

# admin.site.register(User)
@admin.register(SiteConfig)
class SiteConfigAdmin(admin.ModelAdmin):
    list_display = ('id', 'default_expiry_days',)
class HistoricalDataAdmin(admin.ModelAdmin):
    list_display = ('stock', 'datetime', 'open_price', 'high_price', 'low_price', 'close_price', 'volume', 'period', 'interval')
    search_fields = ('stock_symbol', 'stock_ticker')
    list_filter = ('stock', 'period', 'interval')
    ordering = ['datetime']
    list_per_page = 20

class StockFundamentalsDataAdmin(admin.ModelAdmin):
    list_display = ('stock', 'metric_name', 'value')
    search_fields = ('stock__symbol', 'metric_name')
    list_filter = ('stock',)
    ordering = ['stock', 'metric_name']
    list_per_page = 20

class CalculatedMetricsAdmin(admin.ModelAdmin):
    list_display = ('stock', 'key', 'value')
    search_fields = ('stock__symbol', 'key')
    list_filter = ('stock',)
    ordering = ['stock', 'key']
    list_per_page = 20

class MomentumDataAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'latest_price', 'change', 'pct_change', 'period', 'market_cap', 'timestamp')
    search_fields = ('symbol',)
    list_filter = ('period',)
    ordering = ['-timestamp']
    list_per_page = 20

class TickerCriteriaDataAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'latest_price', 'change', 'pct_change', 'market_cap', 'timestamp')
    search_fields = ('symbol',)
    ordering = ['-timestamp']
    list_per_page = 20

class IPOAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'latest_price', 'change', 'pct_change', 'market_cap', 'timestamp')
    search_fields = ('symbol',)
    ordering = ['-timestamp']
    list_per_page = 20

class StockAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'token', 'exchange', 'ticker')
    search_fields = ('symbol', 'ticker')
    list_filter = ('exchange',)
    ordering = ['symbol']
    list_per_page = 20

class BigPlayersAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'latest_price', 'change', 'pct_change', 'market_cap', 'timestamp')
    search_fields = ('symbol',)
    ordering = ['-timestamp']
    list_per_page = 20

class MarketTrendWeeklyAdmin(admin.ModelAdmin):
    list_display = ('monday_date', 'above_ema', 'below_ema', 'sync_date')
    search_fields = ('monday_date',)
    ordering = ['-sync_date']
    list_per_page = 20


class MarketTrendDailyAdmin(admin.ModelAdmin):
    list_display = ('date', 'above_ema', 'below_ema', 'sync_date')
    search_fields = ('monday_date',)
    ordering = ['-sync_date']
    list_per_page = 20

class ReversalDataAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'latest_price', 'change', 'pct_change', 'timestamp')
    search_fields = ('symbol',)
    ordering = ['-timestamp']
    list_per_page = 20

class ThirtyDaySectorDataAdmin(admin.ModelAdmin):
    list_display = ('created_at', 'index_name', 'change', 'pct_change')
    search_fields = ('index_name',)
    ordering = ['-created_at']
    list_per_page = 20

class BreakoutSoonDataAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'latest_price', 'change', 'pct_change', 'market_cap', 'timestamp')
    search_fields = ('symbol',)
    ordering = ['-timestamp']
    list_per_page = 20

class DailyBreakoutDataAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'latest_price', 'change', 'pct_change', 'market_cap', 'timestamp')
    search_fields = ('symbol',)
    ordering = ['-timestamp']
    list_per_page = 20


class IndexPriceAdmin(admin.ModelAdmin):
    list_display = ('ticker', 'close', 'date', 'volume')
    search_fields = ('ticker',)
    ordering = ['-date']
    list_per_page = 20


class QuarterlyFundamentalDataAdmin(admin.ModelAdmin):
    list_display = ('stock', 'metric_name', 'quarter_end_date', 'fiscal_year', 'fiscal_quarter', 'created_at')
    search_fields = ('stock',)
    ordering = ['-created_at']
    list_per_page = 20


class ScreenerJobLogAdmin(admin.ModelAdmin):
    list_display = ('job_name', 'status', 'start_time', 'end_time', 'time_taken_seconds', 'error_message')
    search_fields = ('job_name', 'status')
    list_filter = ('status', 'start_time')
    ordering = ['-start_time']
    list_per_page = 20


class DjangoJobAdmin(admin.ModelAdmin):
    list_display = ('id', 'next_run_time')

class DjangoJobExecutionAdmin(admin.ModelAdmin):
    list_display = ('job', 'status', 'run_time', 'scheduled_run_time')


@admin.register(User)
class CustomUserAdmin(UserAdmin):
    add_form = UserCreateForm     # used by “Add user”
    form = UserUpdateForm     # used by “Change user”
    model = User

    # fields that appear in the two pages
    add_fieldsets = (
        (None, {"classes": ("wide",),
                "fields": ("username", "email", "first_name", "last_name",
                           "password1", "password2", "expiry")}),
    )
    fieldsets = (
        (None, {"fields": ("username", "password","expiry")}),
        ("Personal info", {"fields": ("first_name", "last_name", "email")}),
        ("Permissions",   {"fields": ("is_active", "is_staff",
                                      "is_superuser", "groups",
                                      "user_permissions")}),
        ("Dates",         {"fields": ("last_login", "date_joined")}),
    )

    list_display  = ("username", "email", "first_name", "is_staff", "expiry")
    search_fields = ("username", "email", "first_name", "last_name")
    ordering      = ("username",)


# Registering models with their respective admin classes
admin.site.register(Stock, StockAdmin)
admin.site.register(HistoricalData, HistoricalDataAdmin)
admin.site.register(StockFundamentalsData, StockFundamentalsDataAdmin)
admin.site.register(CalculatedMetrics, CalculatedMetricsAdmin)
admin.site.register(MomentumData, MomentumDataAdmin)
admin.site.register(TickerCriteriaData, TickerCriteriaDataAdmin)
admin.site.register(IPO, IPOAdmin)
admin.site.register(BigPlayers, BigPlayersAdmin)
admin.site.register(BreakoutSoonWeekly)
admin.site.register(IPOData)
admin.site.register(BreakoutSoonData, BreakoutSoonDataAdmin)
admin.site.register(DailyBreakoutData, DailyBreakoutDataAdmin)
admin.site.register(ScreenerJobLog, ScreenerJobLogAdmin)
admin.site.register(ThirtyDaySectorData, ThirtyDaySectorDataAdmin)
admin.site.register(ReversalData, ReversalDataAdmin)
admin.site.register(MarketTrendDaily, MarketTrendDailyAdmin)
admin.site.register(MarketTrendWeekly, MarketTrendWeeklyAdmin)
admin.site.register(IndexPrice, IndexPriceAdmin)
admin.site.register(QuarterlyFundamentalData, QuarterlyFundamentalDataAdmin)
