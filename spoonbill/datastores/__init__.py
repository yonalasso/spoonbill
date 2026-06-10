try:
    from spoonbill.datastores.postgres import PostgresStore
except ImportError:
    PostgresStore = None
