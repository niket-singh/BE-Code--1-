from django.urls import re_path
from service.consumers import NSEConsumer

websocket_urlpatterns = [
    re_path(r'ws/nse-feed/', NSEConsumer.as_asgi()),
]
