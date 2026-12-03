"""Local Superset service configuration."""

import os
from urllib.parse import quote

user = quote(os.environ["POSTGRES_USER"], safe="")
password = quote(os.environ["POSTGRES_PASSWORD"], safe="")
SQLALCHEMY_DATABASE_URI = f'postgresql+psycopg2://{user}:{password}@{os.environ["POSTGRES_HOST"]}:5432/superset'
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False  # The local console runs on loopback HTTP.
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 60,
    "CACHE_KEY_PREFIX": "stratum_charts",
    "CACHE_REDIS_URL": "redis://valkey:6379/0",
}
