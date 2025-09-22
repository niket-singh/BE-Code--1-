from rest_framework import serializers
from service.models import MomentumData, TickerCriteriaData, Trade, Ledger
from rest_framework import serializers
from .models import Stock, IndexPrice
from datetime import datetime, timedelta, timezone
from django.apps import apps



class StockSerializer(serializers.ModelSerializer):
    class Meta:
        model = Stock
        fields = '__all__'


class MomentumDataSerializer(serializers.ModelSerializer):
    latest_price = serializers.FloatField()
    change = serializers.FloatField()
    pct_change = serializers.FloatField()
    price_rating = serializers.IntegerField()
    earning_rating = serializers.IntegerField()
    investo_rating = serializers.IntegerField()
    performance_change = serializers.FloatField()
    performance_pct_change = serializers.FloatField()

    class Meta:
        model = MomentumData
        # fields = ['symbol', 'latest_price', 'change', 'pct_change', 'price_rating']
        fields = '__all__'


class TickerCriteriaDataSerializer(serializers.ModelSerializer):
    latest_price = serializers.FloatField()
    change = serializers.FloatField()
    pct_change = serializers.FloatField()

    class Meta:
        model = TickerCriteriaData
        # fields = ['symbol', 'latest_price', 'change', 'pct_change', 'timestamp']
        fields = '__all__'


class TradeSerializer(serializers.ModelSerializer):
    class Meta:
        model = Trade
        fields = '__all__'
        read_only_fields = ['user']


class LedgerSerializer(serializers.ModelSerializer):
    class Meta:
        model = Ledger
        fields = '__all__'
        read_only_fields = ['user']


class IndexPriceSerializer(serializers.ModelSerializer):
    class Meta:
        model = IndexPrice
        fields = ("ticker", "date", "open", "high", "low", "close", "volume")


class IndexSnapshotSerializer(serializers.Serializer):

    current_value = serializers.DecimalField(max_digits=12, decimal_places=2)
    change = serializers.DecimalField(max_digits=12, decimal_places=2)
    change_percent = serializers.DecimalField(max_digits=6,  decimal_places=2)

    def to_representation(self, obj):
        return {
            "Current Value":  float(round(obj["current_value"], 2)),
            "Change":         float(round(obj["change"], 2)),
            "Change (%)":     float(round(obj["change_percent"], 2)),
        }


MAX_TICKERS = 50
TICKER_MAX_LEN = 500


class StockDownloadSerializer(serializers.Serializer):
    tickers = serializers.ListField(
        child=serializers.CharField(max_length=TICKER_MAX_LEN),
        max_length=MAX_TICKERS,
        allow_empty=False,
    )
    start_date = serializers.DateTimeField(required=False)
    end_date = serializers.DateTimeField(required=False)

    def validate(self, data):
        end = data.get("end_date") or datetime.now(timezone.utc)
        start = data.get("start_date") or (end - timedelta(days=5 * 365))
        if start >= end:
            raise serializers.ValidationError("start_date must be before end_date")
        data["start_date"] = start
        data["end_date"] = end
        return data


class MarketCapSyncRequestSerializer(serializers.Serializer):
    set_index = serializers.IntegerField(min_value=0)
    batch_size = serializers.IntegerField(min_value=1)
