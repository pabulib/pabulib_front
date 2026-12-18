import os
from contextlib import contextmanager
from typing import Iterator

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import Session, declarative_base, sessionmaker

Base = declarative_base()


def _build_database_url() -> str:
    # Prefer DATABASE_URL if provided
    url = os.environ.get("DATABASE_URL")
    if url:
        return url
    # Compose MySQL URL from individual parts
    user = os.environ.get("MYSQL_USER", "pabulib")
    password = os.environ.get("MYSQL_PASSWORD", "pabulib")
    host = os.environ.get("MYSQL_HOST", "db")
    port = os.environ.get("MYSQL_PORT", "3306")
    dbname = os.environ.get("MYSQL_DATABASE", "pabulib")
    # Use PyMySQL driver for pure-Python MySQL connectivity with UTF-8 charset
    return f"mysql+pymysql://{user}:{password}@{host}:{port}/{dbname}?charset=utf8mb4"


DATABASE_URL = _build_database_url()

# Use pool_pre_ping to avoid stale connections when containers restart
engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,  # validate connections before use
    pool_recycle=280,  # proactively recycle MySQL connections (< 5 min) to avoid server timeouts
    future=True,
)
SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
    expire_on_commit=False,  # keep loaded attributes valid after commit
    future=True,
)


def get_runtime_schema_statements() -> list[str]:
    inspector = inspect(engine)
    table_names = set(inspector.get_table_names())
    if "pb_files" not in table_names:
        return []

    columns = {col["name"] for col in inspector.get_columns("pb_files")}
    indexes = {idx["name"] for idx in inspector.get_indexes("pb_files")}
    statements = []

    if "newsletter_issues" in table_names:
        issue_columns = {
            col["name"] for col in inspector.get_columns("newsletter_issues")
        }
        if "greeting_template" not in issue_columns:
            statements.append(
                "ALTER TABLE newsletter_issues ADD COLUMN greeting_template "
                "VARCHAR(255) NOT NULL DEFAULT 'Hi {name},' AFTER preheader"
            )

    if "newsletter_subscribers" in table_names:
        newsletter_columns = {
            col["name"] for col in inspector.get_columns("newsletter_subscribers")
        }
        newsletter_indexes = {
            idx["name"] for idx in inspector.get_indexes("newsletter_subscribers")
        }
        if "name" not in newsletter_columns:
            statements.append(
                "ALTER TABLE newsletter_subscribers ADD COLUMN name VARCHAR(120) NULL AFTER email"
            )
        if "status" not in newsletter_columns:
            statements.append(
                "ALTER TABLE newsletter_subscribers ADD COLUMN status VARCHAR(32) NOT NULL DEFAULT 'active' AFTER is_active"
            )
        if "confirm_token" not in newsletter_columns:
            statements.append(
                "ALTER TABLE newsletter_subscribers ADD COLUMN confirm_token VARCHAR(64) NULL AFTER unsubscribe_token"
            )
        if "ix_newsletter_subscribers_status" not in newsletter_indexes:
            statements.append(
                "CREATE INDEX ix_newsletter_subscribers_status ON newsletter_subscribers (status)"
            )
        if "ix_newsletter_subscribers_confirm_token" not in newsletter_indexes:
            statements.append(
                "CREATE UNIQUE INDEX ix_newsletter_subscribers_confirm_token ON newsletter_subscribers (confirm_token)"
            )

    if "upload_mail_logs" in table_names:
        upload_mail_columns = {
            col["name"] for col in inspector.get_columns("upload_mail_logs")
        }
        upload_mail_indexes = {
            idx["name"] for idx in inspector.get_indexes("upload_mail_logs")
        }
        if "recipient_name" not in upload_mail_columns:
            statements.append(
                "ALTER TABLE upload_mail_logs ADD COLUMN recipient_name VARCHAR(120) NULL AFTER recipient_email"
            )
        if "ix_upload_mail_logs_event_created" not in upload_mail_indexes:
            statements.append(
                "CREATE INDEX ix_upload_mail_logs_event_created ON upload_mail_logs (event, created_at)"
            )

    if "pabustats_analyses" in table_names:
        selected_cost_type = next(
            (col["type"] for col in inspector.get_columns("pabustats_analyses")
             if col["name"] == "selected_cost"), None
        )
        if selected_cost_type is not None and "INT" in str(selected_cost_type).upper():
            statements.append(
                "ALTER TABLE pabustats_analyses MODIFY COLUMN selected_cost DOUBLE NULL"
            )
        pabustats_columns = {
            col["name"] for col in inspector.get_columns("pabustats_analyses")
        }
        pabustats_indexes = {
            idx["name"] for idx in inspector.get_indexes("pabustats_analyses")
        }
        if "file_name" not in pabustats_columns:
            statements.append(
                "ALTER TABLE pabustats_analyses ADD COLUMN file_name VARCHAR(255) NULL AFTER file_id"
            )
        if "captured_approval_share" not in pabustats_columns:
            statements.append(
                "ALTER TABLE pabustats_analyses ADD COLUMN captured_approval_share FLOAT NULL AFTER median_approved_winners"
            )
        if "voters_with_one_funded_choice" not in pabustats_columns:
            statements.append(
                "ALTER TABLE pabustats_analyses ADD COLUMN voters_with_one_funded_choice INTEGER NULL AFTER captured_approval_share"
            )
        if "voters_with_two_funded_choices" not in pabustats_columns:
            statements.append(
                "ALTER TABLE pabustats_analyses ADD COLUMN voters_with_two_funded_choices INTEGER NULL AFTER voters_with_one_funded_choice"
            )
        if "voters_with_three_plus_funded_choices" not in pabustats_columns:
            statements.append(
                "ALTER TABLE pabustats_analyses ADD COLUMN voters_with_three_plus_funded_choices INTEGER NULL AFTER voters_with_two_funded_choices"
            )
        comparison_columns = [
            ("comparison_status", "VARCHAR(32)"),
            ("comparison_rule", "VARCHAR(64)"),
            ("comparison_selected", "VARCHAR(64)"),
            ("winner_jaccard", "FLOAT"),
            ("official_winner_churn", "FLOAT"),
            ("removed_budget_share", "FLOAT"),
            ("added_budget_share", "FLOAT"),
            ("alternative_representation_rate", "FLOAT"),
            ("representation_rate_change", "FLOAT"),
            ("voters_gaining_representation", "INTEGER"),
            ("voters_losing_representation", "INTEGER"),
            ("mean_funded_choices_change", "FLOAT"),
        ]
        for column_name, column_type in comparison_columns:
            if column_name not in pabustats_columns:
                statements.append(
                    f"ALTER TABLE pabustats_analyses ADD COLUMN {column_name} {column_type} NULL"
                )
        if "ix_pabustats_analyses_comparison_status" not in pabustats_indexes:
            statements.append(
                "CREATE INDEX ix_pabustats_analyses_comparison_status ON pabustats_analyses (comparison_status)"
            )
        if "ix_pabustats_analyses_file_name" not in pabustats_indexes:
            statements.append(
                "CREATE UNIQUE INDEX ix_pabustats_analyses_file_name ON pabustats_analyses (file_name)"
            )

    if "pb_rule_comparisons" in table_names:
        comparison_cache_columns = {
            col["name"] for col in inspector.get_columns("pb_rule_comparisons")
        }
        comparison_cache_indexes = {
            idx["name"] for idx in inspector.get_indexes("pb_rule_comparisons")
        }
        if "engine_version" not in comparison_cache_columns:
            statements.append(
                "ALTER TABLE pb_rule_comparisons ADD COLUMN engine_version VARCHAR(32) NULL AFTER alternative_rule"
            )
        comparison_summary_columns = [
            ("comparison_selected", "VARCHAR(64)"),
            ("winner_jaccard", "FLOAT"),
            ("official_winner_churn", "FLOAT"),
            ("removed_budget_share", "FLOAT"),
            ("added_budget_share", "FLOAT"),
            ("alternative_representation_rate", "FLOAT"),
            ("representation_rate_change", "FLOAT"),
            ("voters_gaining_representation", "INTEGER"),
            ("voters_losing_representation", "INTEGER"),
            ("mean_funded_choices_change", "FLOAT"),
        ]
        for column_name, column_type in comparison_summary_columns:
            if column_name not in comparison_cache_columns:
                statements.append(
                    f"ALTER TABLE pb_rule_comparisons ADD COLUMN {column_name} {column_type} NULL"
                )
        # Keep this backfill resumable. MySQL DDL auto-commits, so a deploy can
        # be interrupted after the columns are added but before existing JSON
        # payloads are copied into them. MySQL 5.7 also does not accept DOUBLE
        # as a CAST target; DECIMAL is supported and is safely coerced into the
        # nullable FLOAT summary columns.
        statements.append(
            """
                UPDATE pb_rule_comparisons
                SET
                    comparison_selected = COALESCE(
                        JSON_UNQUOTE(JSON_EXTRACT(data, '$.comparison_details.comparison_selected')),
                        alternative_rule
                    ),
                    winner_jaccard = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.winner_jaccard')) AS DECIMAL(20, 10)),
                    official_winner_churn = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.official_winner_churn')) AS DECIMAL(20, 10)),
                    removed_budget_share = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.removed_budget_share')) AS DECIMAL(20, 10)),
                    added_budget_share = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.added_budget_share')) AS DECIMAL(20, 10)),
                    alternative_representation_rate = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.alternative_representation_rate')) AS DECIMAL(20, 10)),
                    representation_rate_change = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.representation_rate_change')) AS DECIMAL(20, 10)),
                    voters_gaining_representation = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.voters_gaining_representation')) AS SIGNED),
                    voters_losing_representation = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.voters_losing_representation')) AS SIGNED),
                    mean_funded_choices_change = CAST(JSON_UNQUOTE(JSON_EXTRACT(data, '$.sensitivity.mean_funded_choices_change')) AS DECIMAL(20, 10))
                WHERE JSON_VALID(data) = 1
                  AND JSON_UNQUOTE(JSON_EXTRACT(data, '$.ok')) = 'true'
                  AND winner_jaccard IS NULL
                  AND JSON_EXTRACT(data, '$.sensitivity.winner_jaccard') IS NOT NULL
                """
        )
        if (
            "ix_pb_rule_comparisons_rule_engine_churn"
            not in comparison_cache_indexes
        ):
            statements.append(
                "CREATE INDEX ix_pb_rule_comparisons_rule_engine_churn "
                "ON pb_rule_comparisons "
                "(alternative_rule, engine_version, official_winner_churn)"
            )

    # Temporary April 2026 migration: rename target -> beneficiaries in DB schema.
    if "has_target" in columns and "has_beneficiaries" not in columns:
        statements.append(
            "ALTER TABLE pb_files CHANGE COLUMN has_target has_beneficiaries BOOLEAN NOT NULL DEFAULT 0"
        )
        columns.add("has_beneficiaries")
    if "pb_targets" in table_names and "pb_beneficiaries" not in table_names:
        statements.append("RENAME TABLE pb_targets TO pb_beneficiaries")
        table_names.add("pb_beneficiaries")

    if "is_first_addition" not in columns:
        statements.append(
            "ALTER TABLE pb_files ADD COLUMN is_first_addition BOOLEAN NULL"
        )
    if "first_ingested_at" not in columns:
        statements.append(
            "ALTER TABLE pb_files ADD COLUMN first_ingested_at DATETIME NULL"
        )
    if "search_text_norm" not in columns:
        statements.append("ALTER TABLE pb_files ADD COLUMN search_text_norm TEXT NULL")
    if "has_beneficiaries" not in columns:
        statements.append(
            "ALTER TABLE pb_files ADD COLUMN has_beneficiaries BOOLEAN NOT NULL DEFAULT 0"
        )
    if "ix_pb_files_is_first_addition" not in indexes:
        statements.append(
            "CREATE INDEX ix_pb_files_is_first_addition ON pb_files (is_first_addition)"
        )
    if "ix_pb_files_first_ingested_at" not in indexes:
        statements.append(
            "CREATE INDEX ix_pb_files_first_ingested_at ON pb_files (first_ingested_at)"
        )
    if "ix_pb_files_current_mtime_name" not in indexes:
        statements.append(
            "CREATE INDEX ix_pb_files_current_mtime_name ON pb_files (is_current, file_mtime, file_name)"
        )
    if "ix_pb_files_current_ingested" not in indexes:
        statements.append(
            "CREATE INDEX ix_pb_files_current_ingested ON pb_files (is_current, ingested_at)"
        )
    if "ix_pb_files_webpage_current" not in indexes:
        statements.append(
            "CREATE INDEX ix_pb_files_webpage_current ON pb_files (webpage_name, is_current)"
        )

    return statements


def ensure_runtime_schema() -> None:
    statements = get_runtime_schema_statements()
    if not statements:
        return

    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


@contextmanager
def get_session() -> Iterator[Session]:
    session: Session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        # If the underlying DB connection is already broken, rollback itself
        # can fail (e.g., packet sequence errors). Swallow rollback errors so
        # the original exception is preserved and the session can be closed.
        try:
            session.rollback()
        except Exception:
            pass
        raise
    finally:
        session.close()
