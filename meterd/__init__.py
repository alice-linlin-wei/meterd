"""meterd — a broker-less, concurrent usage-metering orchestrator.

A coordinator accepts usage events (customer_id, resource, quantity) as JSON files
on a file-system bus, dispatches them to a pool of worker threads, and applies each
event *exactly-once* to a per-customer ledger. The whole point is the correctness
property: no event is ever double-counted or lost, even under crashes and concurrency.
"""

__version__ = "0.4.0"
