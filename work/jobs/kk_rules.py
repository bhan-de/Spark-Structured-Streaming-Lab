"""
kk_rules.py - the cleaning rules as plain data, in one place.

Imported by the Spark job (kk_parse.py) and by the plain-Python poller
(simple_poller.py), so both apply exactly the same rules. Each rule is
explained in data_findings.md (F-01 event types, F-03 categories) and
ADR-003 (lateness).
"""

# Spelling -> canonical event type. Anything else is quarantined.
EVENT_TYPES = {"view": "view", "page_view": "view", "product_view": "view",
               "add_to_cart": "add_to_cart", "cart_add": "add_to_cart",
               "addtocart": "add_to_cart",
               "purchase": "purchase", "checkout": "purchase"}
# Normalised spelling -> canonical category.
CATEGORIES = {"phones and accessories": "Phones and Accessories",
              "appliances": "Appliances", "fashion": "Fashion",
              "groceries": "Groceries"}

LATE_CLOSE_SECONDS = 48 * 3600      # ADR-003: a day stays open 48 h
FUTURE_SLACK_SECONDS = 300          # clocks may disagree by a few minutes
