import os


def postgres_connection():
    password = os.environ.get("PG_PASSWORD")
    if not password:
        raise RuntimeError("PG_PASSWORD must be set outside the source code")

    host = os.getenv("PG_HOST", "postgres")
    port = os.getenv("PG_PORT", "5432")
    database = os.getenv("PG_DB", "realestate")
    user = os.getenv("PG_USER", "postgres")
    return (
        f"jdbc:postgresql://{host}:{port}/{database}",
        {
            "user": user,
            "password": password,
            "driver": "org.postgresql.Driver",
        },
    )
