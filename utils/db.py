import os

import sqlalchemy
import sqlalchemy.engine


def get_engine() -> sqlalchemy.engine.Engine:
    host = os.environ.get("POSTGRES_HOST")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB")
    user = os.environ.get("POSTGRES_USER")
    password = os.environ.get("POSTGRES_PASSWORD")

    missing = [
        name
        for name, val in [
            ("POSTGRES_HOST", host),
            ("POSTGRES_DB", db),
            ("POSTGRES_USER", user),
            ("POSTGRES_PASSWORD", password),
        ]
        if val is None
    ]
    if missing:
        raise ValueError(f"Missing required environment variables: {', '.join(missing)}")

    url = sqlalchemy.engine.URL.create(
        drivername="postgresql+psycopg2",
        username=user,
        password=password,
        host=host,
        port=int(port),
        database=db,
    )
    return sqlalchemy.create_engine(url)
