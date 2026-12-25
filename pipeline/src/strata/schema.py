"""Schemas and reference lists for GH Archive events.

The raw schema is explicit and deliberately narrow: only the fields silver
keeps are declared, everything else in the (large) payload is skipped by the
JSON parser. It has to read three payload generations, observed on real files:

* until 2025-09: full payloads. ``PushEvent`` carries ``size``, ``distinct_size``
  and ``commits``; ``PullRequestEvent`` has ``action`` in opened / closed /
  reopened and a full ``pull_request`` object with a ``merged`` flag.
* from 2025-10 (GitHub trimmed the Events API): ``PushEvent`` only keeps
  ``repository_id, push_id, ref, head, before``; ``pull_request`` is reduced to
  ``id, number, url, head, base``; new actions appear (labeled, assigned, ...).
* late 2026 files: same trimmed shape, plus ``action = merged`` on
  ``PullRequestEvent`` and a ``DiscussionEvent`` type. No ``PushEvent`` at all.

Every field is nullable in the raw schema. Requiredness is enforced afterwards
(see ``strata.silver``), so that a missing key sends the row to quarantine with
a reason instead of failing the job.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CORRUPT_COLUMN = "_corrupt_record"

RAW_EVENT_SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("type", StringType()),
        StructField("created_at", StringType()),
        StructField(
            "actor",
            StructType([StructField("id", LongType()), StructField("login", StringType())]),
        ),
        StructField(
            "repo",
            StructType([StructField("id", LongType()), StructField("name", StringType())]),
        ),
        StructField("org", StructType([StructField("login", StringType())])),
        StructField(
            "payload",
            StructType(
                [
                    StructField("action", StringType()),
                    StructField("ref", StringType()),
                    StructField("ref_type", StringType()),
                    StructField("number", LongType()),
                    StructField("size", LongType()),
                    StructField("distinct_size", LongType()),
                    StructField(
                        "pull_request",
                        StructType(
                            [
                                StructField("number", LongType()),
                                StructField("merged", BooleanType()),
                            ]
                        ),
                    ),
                    StructField("issue", StructType([StructField("number", LongType())])),
                    StructField("release", StructType([StructField("tag_name", StringType())])),
                ]
            ),
        ),
        # Filled by from_json (PERMISSIVE mode) with the raw text of a record it could
        # not parse cleanly.
        StructField(CORRUPT_COLUMN, StringType()),
    ]
)

SILVER_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("type", StringType(), nullable=False),
        StructField("created_at", TimestampType(), nullable=False),
        StructField("actor_id", LongType(), nullable=False),
        StructField("actor_login", StringType(), nullable=False),
        StructField("is_bot", BooleanType(), nullable=False),
        StructField("repo_id", LongType(), nullable=False),
        StructField("repo_name", StringType(), nullable=False),
        StructField("org_login", StringType()),
        StructField("action", StringType()),
        StructField("ref", StringType()),
        StructField("ref_type", StringType()),
        StructField("pr_number", LongType()),
        StructField("pr_merged", BooleanType()),
        StructField("issue_number", LongType()),
        StructField("push_size", IntegerType()),
        StructField("push_distinct_size", IntegerType()),
        StructField("release_tag", StringType()),
    ]
)
SILVER_COLUMNS = [field.name for field in SILVER_SCHEMA.fields]

# Columns that must be present for a row to enter silver.
REQUIRED_SILVER_COLUMNS = [
    "event_id",
    "type",
    "created_at",
    "actor_id",
    "actor_login",
    "repo_id",
    "repo_name",
]

# Event types documented by GitHub on 2026-12-24:
# https://docs.github.com/en/rest/using-the-rest-api/github-event-types
# An unknown type is not an error (GitHub can add types): it raises a warning.
KNOWN_EVENT_TYPES = frozenset(
    {
        "CommitCommentEvent",
        "CreateEvent",
        "DeleteEvent",
        "DiscussionEvent",
        "ForkEvent",
        "GollumEvent",
        "IssueCommentEvent",
        "IssuesEvent",
        "MemberEvent",
        "PublicEvent",
        "PullRequestEvent",
        "PullRequestReviewCommentEvent",
        "PullRequestReviewEvent",
        "PushEvent",
        "ReleaseEvent",
        "WatchEvent",
    }
)

# Bot detection. GitHub Apps act under a login ending in "[bot]": that suffix
# alone flags 22.7 % of the events of 2025-09-10 15h and 32.6 % of 2026-12-21 15h.
# The list below adds automation that runs under a regular user account. Every
# entry was found in the 2025-09-10 15h sample (event count in the comment); it
# is a floor, not a census: scripted personal accounts are not detectable by name.
BOT_LOGIN_SUFFIX = "[bot]"
KNOWN_BOT_LOGINS = frozenset(
    {
        "Copilot",  # 1148: GitHub Copilot coding agent and code review
        "direwolf-github",  # 236: CI account creating and deleting test branches
        "regro-cf-autotick-bot",  # 198: conda-forge version update bot
        "DevExpressExampleBot",  # 131: DevExpress examples sync
        "mateacademy-ai-mentor",  # 125: automated pull request reviews
        "renovate-bot",  # 49: Renovate, user account flavour
        "elasticmachine",  # 36: Elastic CI
        "k8s-ci-robot",  # 29: Kubernetes Prow
        "facebook-github-bot",  # 28: Meta source sync
        "azure-sdk",  # 17: Azure SDK automation
        "coveralls",  # 13: coverage comments
        "codecov-commenter",  # 10: coverage comments
        "engine-flutter-autoroll",  # 8: Flutter dependency roller
        "pytorchmergebot",  # 5: PyTorch merge bot
        "weblate",  # 5: translation sync
        "CLAassistant",  # 4: contributor licence checks
        "openshift-merge-robot",  # 2: OpenShift Prow
    }
)
