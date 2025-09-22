import sys
import logging
from django.apps import AppConfig


logger = logging.getLogger(__name__)


class ServiceConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'service'

    def ready(self):
        if 'runserver' in sys.argv or 'stocks.asgi:application' in sys.argv:
            try:
                # scheduler_base.start()
                logger.info("Scheduler started successfully.")
            except Exception as e:
                logger.error(f"Failed to start scheduler: {e}")
        else:
            logger.info("Scheduler not started. Not a server command.")
