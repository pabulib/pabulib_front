from datetime import datetime
from typing import Optional

from sqlalchemy import (
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.orm import Mapped, mapped_column

from .db import Base


def _group_key(country: str, unit: str, instance: str, subunit: str) -> str:
    parts = [country or "", unit or "", instance or "", subunit or ""]
    return "|".join(p.strip().lower() for p in parts)


class AdminUser(Base):
    __tablename__ = "admin_users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    username: Mapped[str] = mapped_column(
        String(150), unique=True, nullable=False, index=True
    )
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )


class NewsletterSubscriber(Base):
    __tablename__ = "newsletter_subscribers"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    email: Mapped[str] = mapped_column(
        String(254), nullable=False, unique=True, index=True
    )
    name: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    is_active: Mapped[bool] = mapped_column(
        Boolean, default=True, nullable=False, index=True
    )
    status: Mapped[str] = mapped_column(
        String(32), default="active", nullable=False, index=True
    )
    unsubscribe_token: Mapped[str] = mapped_column(
        String(64), nullable=False, unique=True, index=True
    )
    confirm_token: Mapped[Optional[str]] = mapped_column(
        String(64), nullable=True, unique=True, index=True
    )
    source: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )
    confirmed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    unsubscribed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False
    )

    __table_args__ = (
        Index("ix_newsletter_subscribers_active_created", "is_active", "created_at"),
    )


class NewsletterIssue(Base):
    __tablename__ = "newsletter_issues"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    subject: Mapped[str] = mapped_column(String(255), nullable=False)
    preheader: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    greeting_template: Mapped[str] = mapped_column(
        String(255), default="Hi {name},", server_default="Hi {name},", nullable=False
    )
    body_markdown: Mapped[str] = mapped_column(Text, nullable=False)
    body_html: Mapped[str] = mapped_column(MEDIUMTEXT, nullable=False)
    source_blog_slug: Mapped[Optional[str]] = mapped_column(
        String(255), nullable=True, index=True
    )
    status: Mapped[str] = mapped_column(
        String(32), default="draft", nullable=False, index=True
    )
    recipient_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    sent_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    failed_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )
    sent_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True, index=True
    )
    created_by_admin_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id"), nullable=True
    )

    __table_args__ = (Index("ix_newsletter_issues_created_at", "created_at"),)


class NewsletterTemplate(Base):
    __tablename__ = "newsletter_templates"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    key: Mapped[str] = mapped_column(String(64), nullable=False, unique=True, index=True)
    subject: Mapped[str] = mapped_column(String(255), nullable=False)
    body_markdown: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False
    )


class NewsletterReminder(Base):
    __tablename__ = "newsletter_reminders"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    subscriber_id: Mapped[int] = mapped_column(Integer, ForeignKey("newsletter_subscribers.id"), nullable=False, index=True)
    subject: Mapped[str] = mapped_column(String(255), nullable=False)
    body_markdown: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, nullable=False, index=True)
    created_by_admin_id: Mapped[Optional[int]] = mapped_column(Integer, ForeignKey("admin_users.id"), nullable=True)

    __table_args__ = (Index("ix_newsletter_reminders_subscriber_created", "subscriber_id", "created_at"),)


class UploadMailLog(Base):
    __tablename__ = "upload_mail_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    recipient_email: Mapped[str] = mapped_column(String(254), nullable=False, index=True)
    recipient_name: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    subject: Mapped[str] = mapped_column(String(255), nullable=False)
    file_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    file_names: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(
        String(32), default="pending", nullable=False, index=True
    )
    reason: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False, index=True
    )
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    created_by_admin_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id"), nullable=True
    )

    __table_args__ = (
        Index("ix_upload_mail_logs_event_created", "event", "created_at"),
    )


class PBFile(Base):
    __tablename__ = "pb_files"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    file_name: Mapped[str] = mapped_column(String(255), nullable=False)
    path: Mapped[str] = mapped_column(String(512), nullable=False)

    country: Mapped[Optional[str]] = mapped_column(String(120))
    unit: Mapped[Optional[str]] = mapped_column(String(255))
    instance: Mapped[Optional[str]] = mapped_column(String(120))
    subunit: Mapped[Optional[str]] = mapped_column(String(255))
    webpage_name: Mapped[Optional[str]] = mapped_column(String(512))
    year: Mapped[Optional[int]] = mapped_column(Integer)

    description: Mapped[Optional[str]] = mapped_column(Text)
    currency: Mapped[Optional[str]] = mapped_column(String(16))
    num_votes: Mapped[Optional[int]] = mapped_column(Integer)
    num_projects: Mapped[Optional[int]] = mapped_column(Integer)
    num_selected_projects: Mapped[Optional[int]] = mapped_column(Integer)
    budget: Mapped[Optional[int]] = mapped_column(Integer)
    vote_type: Mapped[Optional[str]] = mapped_column(String(64))
    vote_length: Mapped[Optional[float]] = mapped_column()
    fully_funded: Mapped[bool] = mapped_column(Boolean, default=False)
    experimental: Mapped[bool] = mapped_column(Boolean, default=False)
    rule_raw: Mapped[Optional[str]] = mapped_column(String(255))
    edition: Mapped[Optional[str]] = mapped_column(String(64))
    language: Mapped[Optional[str]] = mapped_column(String(32))
    quality: Mapped[Optional[float]] = mapped_column()

    # Geo info
    has_geo: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    # Project metadata flags
    has_beneficiaries: Mapped[bool] = mapped_column(
        Boolean, default=False, index=True
    )
    has_category: Mapped[bool] = mapped_column(Boolean, default=False, index=True)

    # Meta constraints for fast filtering
    min_length: Mapped[Optional[int]] = mapped_column(Integer)
    max_length: Mapped[Optional[int]] = mapped_column(Integer)
    min_sum_points: Mapped[Optional[int]] = mapped_column(Integer)
    max_sum_points: Mapped[Optional[int]] = mapped_column(Integer)
    max_sum_cost: Mapped[Optional[int]] = mapped_column(Integer)
    max_sum_cost_per_category: Mapped[Optional[int]] = mapped_column(Integer)
    max_total_cost: Mapped[Optional[int]] = mapped_column(Integer)

    # Versioning & timestamps
    file_mtime: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    first_ingested_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True, index=True
    )
    is_first_addition: Mapped[Optional[bool]] = mapped_column(
        Boolean, default=None, index=True
    )
    is_current: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    supersedes_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("pb_files.id"), nullable=True
    )
    search_text_norm: Mapped[Optional[str]] = mapped_column(Text)

    # Keep this reasonably small to avoid MySQL index length limits (utf8mb4: 4 bytes/char)
    # We'll also create explicit prefix indexes below.
    group_key: Mapped[str] = mapped_column(String(255))

    __table_args__ = (
        # Standalone index on group_key with a safe prefix length for MySQL utf8mb4
        # Use positional mysql_length to ensure the dialect emits prefix length SQL.
        Index("ix_pb_files_group_key", "group_key", mysql_length=191),
        # Keep multiple versions per group, but only one is_current should be True
        # Only the first column needs a prefix length; provide a per-column mapping
        Index(
            "ix_pb_files_group_current",
            "group_key",
            "is_current",
            mysql_length={"group_key": 191},
        ),
        Index("ix_pb_files_current_mtime_name", "is_current", "file_mtime", "file_name"),
        Index("ix_pb_files_current_ingested", "is_current", "ingested_at"),
        Index("ix_pb_files_webpage_current", "webpage_name", "is_current"),
    )


class PBComment(Base):
    __tablename__ = "pb_comments"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), index=True, nullable=False
    )
    idx: Mapped[int] = mapped_column(
        Integer, nullable=False
    )  # 1-based index in META comments
    text: Mapped[str] = mapped_column(Text, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)

    # Optional: backref to PBFile (not strictly needed)
    # file = relationship("PBFile", backref="comments")

    __table_args__ = (
        UniqueConstraint("file_id", "idx", name="uq_pb_comments_file_idx"),
    )


class PBCategory(Base):
    __tablename__ = "pb_categories"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), index=True, nullable=False
    )
    # Original token as found in PROJECTS (preserve case for display)
    value: Mapped[str] = mapped_column(String(255), nullable=False)
    # Normalized key for grouping/case-insensitive comparisons
    norm: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    # How many projects in this file had this category (optional; for info)
    count_in_file: Mapped[int] = mapped_column(Integer, default=1)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)

    __table_args__ = (
        UniqueConstraint("file_id", "norm", name="uq_pb_categories_file_norm"),
        Index("ix_pb_categories_norm_prefix", "norm", mysql_length=191),
    )


class PBBeneficiary(Base):
    __tablename__ = "pb_beneficiaries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), index=True, nullable=False
    )
    value: Mapped[str] = mapped_column(String(255), nullable=False)
    norm: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    count_in_file: Mapped[int] = mapped_column(Integer, default=1)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)

    __table_args__ = (
        UniqueConstraint("file_id", "norm", name="uq_pb_beneficiaries_file_norm"),
        Index("ix_pb_beneficiaries_norm_prefix", "norm", mysql_length=191),
    )


class RefreshState(Base):
    __tablename__ = "refresh_state"

    key: Mapped[str] = mapped_column(String(50), primary_key=True)
    last_refresh_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    last_completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True
    )


class DownloadSnapshot(Base):
    """Minimal link record for a permanent download token."""

    __tablename__ = "download_snapshots"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    # Unique identifier for this snapshot (deterministic hash based on file set)
    snapshot_id: Mapped[str] = mapped_column(
        String(64), unique=True, nullable=False, index=True
    )

    # Display/download details
    download_name: Mapped[str] = mapped_column(String(255), nullable=False)

    # Metadata
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )

    # Status
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)

    __table_args__ = (Index("ix_download_snapshots_created_at", "created_at"),)


class DownloadSnapshotContext(Base):
    """Request-scoped metadata for rendering snapshot explanations."""

    __tablename__ = "download_snapshot_contexts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    context_id: Mapped[str] = mapped_column(
        String(32), unique=True, nullable=False, index=True
    )
    snapshot_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("download_snapshots.snapshot_id"),
        nullable=False,
        index=True,
    )
    download_name: Mapped[str] = mapped_column(String(255), nullable=False)
    filters_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )

    __table_args__ = (
        Index("ix_download_snapshot_contexts_created_at", "created_at"),
        Index("ix_download_snapshot_contexts_snapshot_id", "snapshot_id"),
    )


class DownloadSnapshotFile(Base):
    """Minimal mapping of link token to exact PBFile record IDs."""

    __tablename__ = "download_snapshot_files"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    snapshot_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("download_snapshots.snapshot_id"),
        nullable=False,
        index=True,
    )

    # Exact PBFile.id captured at link creation time (stable version semantics)
    file_id: Mapped[int] = mapped_column(Integer, nullable=False)

    __table_args__ = (
        UniqueConstraint("snapshot_id", "file_id", name="uq_snapshot_file"),
        Index("ix_download_snapshot_files_snapshot", "snapshot_id"),
        Index("ix_download_snapshot_files_file_id", "file_id"),
    )


class PBVisualization(Base):
    """Cache for computed visualization data per PB file."""

    __tablename__ = "pb_visualizations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    
    # Link to specific file version (each version has unique file_id)
    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), unique=True, nullable=False, index=True
    )
    
    # JSON blob containing all visualization data (MEDIUMTEXT for large datasets)
    data: Mapped[str] = mapped_column(MEDIUMTEXT, nullable=False)
    
    # When this was computed
    computed_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )
    
    # Track file modification time for cache invalidation
    file_mtime: Mapped[datetime] = mapped_column(DateTime, nullable=False)

    __table_args__ = (Index("ix_pb_visualizations_computed_at", "computed_at"),)


class PBRuleComparison(Base):
    """Cache for computed rule comparison data per PB file and rule configuration."""

    __tablename__ = "pb_rule_comparisons"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), nullable=False, index=True
    )
    alternative_rule: Mapped[str] = mapped_column(String(64), nullable=False)
    engine_version: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    comparison_selected: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    winner_jaccard: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    official_winner_churn: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    removed_budget_share: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    added_budget_share: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    alternative_representation_rate: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    representation_rate_change: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    voters_gaining_representation: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    voters_losing_representation: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    mean_funded_choices_change: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    data: Mapped[str] = mapped_column(MEDIUMTEXT, nullable=False)
    computed_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )
    file_mtime: Mapped[datetime] = mapped_column(DateTime, nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "file_id",
            "alternative_rule",
            name="uq_pb_rule_comparisons_file_rule",
        ),
        Index(
            "ix_pb_rule_comparisons_rule_engine_churn",
            "alternative_rule",
            "engine_version",
            "official_winner_churn",
        ),
        Index("ix_pb_rule_comparisons_computed_at", "computed_at"),
    )


class PBRuleComparisonJob(Base):
    """Durable queue entry for rule comparisons computed outside Gunicorn."""

    __tablename__ = "pb_rule_comparison_jobs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), nullable=False, index=True
    )
    alternative_rule: Mapped[str] = mapped_column(String(64), nullable=False)
    engine_version: Mapped[str] = mapped_column(String(32), nullable=False)
    file_mtime: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="pending", index=True
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    requested_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)

    __table_args__ = (
        UniqueConstraint(
            "file_id",
            "alternative_rule",
            "engine_version",
            name="uq_pb_rule_comparison_jobs_file_rule_engine",
        ),
        Index(
            "ix_pb_rule_comparison_jobs_status_requested",
            "status",
            "requested_at",
        ),
    )


class PabustatsAnalysis(Base):
    """Versioned cache for recorded-outcome Pabustats metrics."""

    __tablename__ = "pabustats_analyses"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), unique=True, nullable=False, index=True
    )
    file_name: Mapped[Optional[str]] = mapped_column(
        String(255), unique=True, nullable=True, index=True
    )
    file_mtime: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    schema_version: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    message: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)

    analysed_voters: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    selected_cost: Mapped[Optional[float]] = mapped_column(Float(53), nullable=True)
    budget_utilisation: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    represented_voters: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    unrepresented_voters: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    representation_rate: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    mean_approved_winners: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    median_approved_winners: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    captured_approval_share: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    voters_with_one_funded_choice: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    voters_with_two_funded_choices: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    voters_with_three_plus_funded_choices: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    comparison_status: Mapped[Optional[str]] = mapped_column(String(32), nullable=True, index=True)
    comparison_rule: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    comparison_selected: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    winner_jaccard: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    official_winner_churn: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    removed_budget_share: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    added_budget_share: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    alternative_representation_rate: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    representation_rate_change: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    voters_gaining_representation: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    voters_losing_representation: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    mean_funded_choices_change: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    data: Mapped[str] = mapped_column(MEDIUMTEXT, nullable=False)
    computed_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False, index=True
    )

    __table_args__ = (
        Index("ix_pabustats_analyses_status_computed", "status", "computed_at"),
    )


class CheckerValidationCache(Base):
    """Persistent checker results cache for current PB files."""

    __tablename__ = "checker_validation_cache"

    # One latest checker result per PBFile record id
    file_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("pb_files.id"), primary_key=True, nullable=False
    )

    # Raw checker payload (serialized JSON dict)
    validation_json: Mapped[str] = mapped_column(MEDIUMTEXT, nullable=False)

    # Denormalized summary for fast UI/filtering
    checker_status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    error_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    warning_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    # Snapshot info used to invalidate stale cache after file updates
    file_mtime: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    checker_version: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)

    checked_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False, index=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False
    )

    __table_args__ = (
        Index("ix_checker_validation_cache_checked_at", "checked_at"),
    )
