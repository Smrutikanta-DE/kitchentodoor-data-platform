# Data Contract: Order Events

| Field | Value |
|---|---|
| Contract name | `order_events` |
| Version | 1.0 |
| Producer | KitchenToDoor ordering app (simulated by `generator/`) |
| Transport (batch, Phases 2–8) | One file per day in Azure Data Lake Storage: `order_events_YYYY-MM-DD.jsonl` |
| Transport (streaming, Phase 9) | Azure Event Hubs, hub `orders`; partition key `order_id` |
| Format | JSON Lines, UTF-8: one JSON event per line |
| Consumers | Databricks Bronze layer |

## Order lifecycle

Every order emits a sequence of events:

```
ORDER_PLACED → ORDER_ACCEPTED → ORDER_PREPARED → ORDER_PICKED_UP → ORDER_DELIVERED
                     └──────────────── ORDER_CANCELLED (can happen at any stage before pickup)
```

## Schema

| Field | Type | Required | Description | Rules |
|---|---|---|---|---|
| `event_id` | string (UUID) | Yes | Unique ID of this event | Unique; used for deduplication |
| `event_type` | string | Yes | Lifecycle stage | One of the 6 values above |
| `event_ts` | string (ISO-8601, UTC) | Yes | When the event happened in the app | e.g. `2026-11-29T14:05:22Z` |
| `schema_version` | string | Yes | Contract version | `"1.0"` |
| `order_id` | string | Yes | Order identifier | Format `ORD-` + 8 digits |
| `customer_id` | string | Yes | Customer identifier | Format `CUST-` + 6 digits |
| `restaurant_id` | string | Yes | Restaurant identifier | Must exist in restaurants reference data |
| `rider_id` | string | No | Delivery partner | Null until `ORDER_PICKED_UP` |
| `city` | string | Yes | City of the order | One of: Bhubaneswar, Bengaluru, Hyderabad, Pune, Kolkata |
| `items` | array | Only on `ORDER_PLACED` | Ordered items | Each item: `item_id` (string), `quantity` (int ≥ 1), `unit_price` (decimal ≥ 0) |
| `order_amount` | decimal | Only on `ORDER_PLACED` | Total of items, in INR | ≥ 0 and = sum(quantity × unit_price) |
| `delivery_fee` | decimal | Only on `ORDER_PLACED` | Delivery charge, in INR | ≥ 0 |
| `payment_method` | string | Only on `ORDER_PLACED` | How the customer paid | One of: UPI, CARD, COD, WALLET |
| `cancel_reason` | string | Only on `ORDER_CANCELLED` | Why it was cancelled | One of: CUSTOMER_CHANGED_MIND, RESTAURANT_BUSY, PAYMENT_FAILED, NO_RIDER |

## Sample event

```json
{
  "event_id": "8f14e45f-ceea-4c6b-9f3a-2b1d5e7a9c01",
  "event_type": "ORDER_PLACED",
  "event_ts": "2026-11-29T14:05:22Z",
  "schema_version": "1.0",
  "order_id": "ORD-00012345",
  "customer_id": "CUST-004521",
  "restaurant_id": "REST-0042",
  "rider_id": null,
  "city": "Bhubaneswar",
  "items": [
    {"item_id": "ITEM-0101", "quantity": 2, "unit_price": 180.00},
    {"item_id": "ITEM-0107", "quantity": 1, "unit_price": 95.00}
  ],
  "order_amount": 455.00,
  "delivery_fee": 30.00,
  "payment_method": "UPI",
  "cancel_reason": null
}
```

## Known data quality issues (deliberately simulated)

Real event streams are messy. The generator injects these on purpose so the Silver layer has real problems to solve:

| Issue | Approx. rate | How Silver handles it |
|---|---|---|
| Duplicate events (same `event_id` sent twice) | 2% | Deduplicate on `event_id` |
| Late events (arrive up to 30 min after `event_ts`, so some land in the next day's file) | 3% | Use `event_ts`, not file date, for business time |
| Missing `city` | 1% | Quarantine table |
| Negative or mismatched `order_amount` | 1% | Quarantine table |
| Unknown `event_type` value | 0.5% | Quarantine table |

## Change policy

- Adding a new optional field → minor version (1.1), consumers must not break.
- Removing or renaming a field, or changing a type → major version (2.0), agreed with consumers first.
