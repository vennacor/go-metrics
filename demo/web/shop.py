import json
import os

import redis
from django.conf import settings
from django.core.wsgi import get_wsgi_application
from django.http import JsonResponse
from django.urls import include, path
from django.views.decorators.http import require_POST


def connect(variable):
    return redis.Redis.from_url(os.environ[variable], socket_timeout=2, socket_connect_timeout=2)


store = connect("REDIS_URL")
queue = connect("QUEUE_URL")


def redis_client():
    return store


settings.configure(
    ALLOWED_HOSTS=["*"],
    LOGGING={
        "version": 1,
        "disable_existing_loggers": False,
        "handlers": {"console": {"class": "logging.StreamHandler"}},
        "loggers": {"django.request": {"handlers": ["console"]}},
    },
    ROOT_URLCONF=__name__,
    INSTALLED_APPS=["django_metrics"],
    MIDDLEWARE=["django_metrics.middleware.MetricsMiddleware"],
    METRICS={
        "LICENSE": "community",
        "NAMESPACE": "shop",
        "PREFIX": "metrics:",
        "REDIS_CLIENT": "shop.redis_client",
        "DEFAULT_LABELS": {"environment": "demo"},
    },
)
application = get_wsgi_application()

from django_metrics import metrics  # noqa: E402

jobs_total = metrics.counter("jobs_total", "Jobs", ["queue", "result"])


@require_POST
def orders(request):
    job = {"id": queue.incr("order_id"), "fail": request.GET.get("fail") == "1"}
    queue.rpush("jobs", json.dumps(job))
    jobs_total.inc(queue="mail", result="queued")
    return JsonResponse(job)


urlpatterns = [path("orders", orders), path("", include("django_metrics.urls"))]
