"""Centralized SQLAlchemy ORM table registry for metadata discovery.

Purpose and Overview:
    Imports and re-exports all SQLAlchemy ORM table classes from
    ``src.db.tables`` so ``Base.metadata`` registers every table, foreign key,
    index, and constraint before Alembic migrations or application queries run.

Key Components:
    - ``Addon``: Monthly subscription add-ons catalog table.
    - ``BillingTransaction``: Append-only financial ledger table for subscriptions and add-ons.
    - ``Channel``: Connected messaging platform channels table.
    - ``Conversation``: Customer conversation threads table.
    - ``File``: Uploaded knowledge base documents table.
    - ``Order``: Customer orders extracted from chat sessions table.
    - ``Plan``: Base subscription plans catalog table.
    - ``User``: Platform tenants and users table.
    - ``__all__``: Explicit public export list of registered ORM table classes.
"""


# #############################################################################
# IMPORTS
# #############################################################################


from __future__ import annotations

from src.db.tables.addones import Addon
from src.db.tables.billing_transactions import BillingTransaction
from src.db.tables.channels import Channel
from src.db.tables.conversations import Conversation
from src.db.tables.files import File
from src.db.tables.orders import Order
from src.db.tables.plans import Plan
from src.db.tables.users import User


# #############################################################################
# PUBLIC TABLE EXPORTS
# #############################################################################


__all__: list[str] = [
    "Addon",
    "BillingTransaction",
    "Channel",
    "Conversation",
    "File",
    "Order",
    "Plan",
    "User",
]
