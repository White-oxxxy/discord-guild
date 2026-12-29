from warnings import catch_warnings, filterwarnings

import sqlalchemy as sa
from sqlalchemy.dialects import registry
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.exc import SAWarning
from sqlalchemy_cockroachdb.asyncpg import CockroachDBDialect_asyncpg


class MigrationDialect(CockroachDBDialect_asyncpg):
    supports_statement_cache = True

    def get_table_names(self, conn, schema=None, **kw) -> list[str]:
        tables = sa.text(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = :schema AND table_type = 'BASE TABLE'"
        )
        namespace = schema or self.default_schema_name

        return list(conn.scalars(tables, {"schema": namespace}))

    def get_multi_table_options(self, *args, **kwargs):
        options = dict(super().get_multi_table_options(*args, **kwargs))

        for table_options in options.values():
            table_options.pop("postgresql_using", None)
            table_options.pop("postgresql_tablespace", None)

        return options.items()

    def get_multi_foreign_keys(
        self,
        connection,
        schema,
        filter_names,
        scope,
        kind,
        postgresql_ignore_search_path=False,
        **kw,
    ):
        return dict(
            DefaultDialect.get_multi_foreign_keys(
                self,
                connection,
                schema=schema,
                filter_names=filter_names,
                scope=scope,
                kind=kind,
                postgresql_ignore_search_path=postgresql_ignore_search_path,
                **kw,
            )
        ).items()

    def get_multi_indexes(self, connection, schema, filter_names, scope, kind, **kw):
        indexes = dict(
            super().get_multi_indexes(
                connection, schema, filter_names, scope, kind, **kw
            )
        )

        stored = connection.execute(
            sa.text(
                "SELECT table_name, index_name, column_name "
                "FROM information_schema.statistics "
                "WHERE table_schema = :schema AND storing::bool "
                "ORDER BY seq_in_index"
            ),
            {"schema": schema or self.default_schema_name},
        )
        included: dict[tuple[str, str], list[str]] = {}

        for table, name, column in stored:
            included.setdefault((table, name), []).append(column)

        for (_, table), table_indexes in indexes.items():
            for index in table_indexes:
                columns = included.get((table, index["name"]))

                if columns:
                    index["column_names"] = [
                        name for name in index["column_names"] if name not in columns
                    ]
                    index["include_columns"] = columns
                    index.setdefault("dialect_options", {})["postgresql_include"] = (
                        columns
                    )

                sorting = index.get("column_sorting", {})

                for name, order in list(sorting.items()):
                    if order == ("nulls_first",):
                        del sorting[name]

        return indexes

    def get_columns(self, conn, table_name, schema=None, **kw):
        with catch_warnings():
            filterwarnings(
                "ignore", "Could not parse type name 'USER-DEFINED'", SAWarning
            )
            columns = super().get_columns(conn, table_name, schema, **kw)

        rows = conn.execute(
            sa.text(
                """SELECT column_name, crdb_sql_type
                   FROM information_schema.columns
                   WHERE table_schema = :schema AND table_name = :table"""
            ),
            {"schema": schema or self.default_schema_name, "table": table_name},
        )
        types = {name: sql_type for name, sql_type in rows}

        for column in columns:
            sql_type = types[column["name"]]

            if sql_type == "TIMESTAMPTZ":
                column["type"] = sa.TIMESTAMP(timezone=True)
            elif sql_type == "BYTES":
                column["type"] = sa.LargeBinary()
            elif sql_type == "INT8":
                column["type"] = sa.BigInteger()
            elif column["type"] is sa.types.NULLTYPE and "." in sql_type:
                column["type"] = sa.Enum(name=sql_type.split(".")[-1])

        return columns


def migration_url(url: sa.URL) -> sa.URL:
    registry.register("cockroachdb.migrations", __name__, "MigrationDialect")

    return url.set(drivername="cockroachdb+migrations")
