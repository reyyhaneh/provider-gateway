"""
ASGI config for config project.

It exposes the ASGI callable as a module-level variable named ``application``.

For more information on this file, see
https://docs.djangoproject.com/en/5.2/howto/deployment/asgi/
"""

import os

from django.core.asgi import get_asgi_application

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'config.settings')

from gateway.services.connection_pool import ProviderPoolMiddleware

from gateway.services.traffic_middleware import TrafficControlMiddleware

from gateway.services.observability_middleware import ObservabilityMiddleware

application = ObservabilityMiddleware(
    TrafficControlMiddleware(ProviderPoolMiddleware(get_asgi_application()))
)
