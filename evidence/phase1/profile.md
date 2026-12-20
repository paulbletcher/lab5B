# Feed profile: /opt/kloudkart/landing
_generated 2026-12-18 13:32:17 UTC_

## Files
- events_*.csv files: 600 (sequence 2-601)
- gaps in sequence numbers: 0
- files with NO header row: 11
- files whose header has an extra column: 10 ({'ab_variant': 10})
- header-less files that also carry an extra column: 0
- files byte-for-byte identical to an earlier file (re-uploads): 200
    events_000402_20261218T130818.csv == events_000202_20261218T114526.csv
    events_000403_20261218T130819.csv == events_000203_20261218T114529.csv
    events_000404_20261218T130819.csv == events_000204_20261218T114532.csv
    events_000405_20261218T130819.csv == events_000205_20261218T114535.csv
    events_000406_20261218T130820.csv == events_000206_20261218T114538.csv
    events_000407_20261218T130820.csv == events_000207_20261218T114541.csv
    events_000408_20261218T130821.csv == events_000208_20261218T114544.csv
    events_000409_20261218T130821.csv == events_000209_20261218T114547.csv
    events_000410_20261218T130821.csv == events_000210_20261218T114550.csv
    events_000411_20261218T130822.csv == events_000211_20261218T114553.csv
    ... and 190 more
- leftover .partial files: 0; other unexpected files: 0

## Row reconciliation
| bucket | rows | % |
| --- | ---: | ---: |
| clean (after normalising) | 30,877 | 64.77 |
| duplicate: exact copy | 16,209 | 34.00 |
| quarantine | 487 | 1.02 |
| duplicate: event_id reused, different content | 102 | 0.21 |
| **total** | **47,675** | |

Data rows read: 47,675. Reconciles: YES

- exact copies inside the same file: 230
- exact copies of a row from an earlier file: 15,979
- event_id reused by a different row: 102
    - of those, the row's other fields match another row in the same file (a copy wearing an old id): 102
    - of those, the id's FIRST row was itself quarantined (dedupe on clean rows only would let the copy in): 1

## Would-quarantine rows by primary reason
- quantity zero or negative: 172
- price missing/unparseable: 109
- bad event_time: 88
- short row (4 of 12 fields): 21
- short row (8 of 12 fields): 19
- short row (7 of 12 fields): 16
- short row (5 of 12 fields): 15
- short row (10 of 12 fields): 15
- short row (9 of 12 fields): 12
- short row (6 of 12 fields): 12
- short row (11 of 12 fields): 8

## Every issue seen (a row can have more than one; duplicates excluded)
- event_type spelling: 15,387
- blank customer_id (guest?): 13,218
- price in pesewas (GHp): 363
- quantity zero or negative: 172
- category case/spacing/&: 154
- blank session_id: 126
- blank product_id: 125
- short row: 118
- price missing/unparseable: 109
- bad event_time: 88
- city with region suffix: 70
- price written as currency_prefix: 49
- price written as thousands_separator: 40

## Event time
Formats:
- iso_space: 24,902
- iso_T_utc_offset: 4,041
- epoch_millis: 1,702
- dd/mm/yyyy_hh:mm (no seconds): 513
- INVALID: 88

Lateness = file name timestamp minus event_time (assumes both are UTC; check the median below looks like a few seconds):
- 0-30 s: 29,738
- 30 s - 2 min: 388
- 2 - 30 min: 904
- over 1 hour: 128
- median 13 s, p95 25 s, p99 1200 s, max 30.0 h

## Spellings and values
- **event_type**: 'view': 12997, 'product_view': 4460, 'View': 4438, 'PAGE_VIEW': 4404, 'add_to_cart': 2401, 'cart_add': 868, 'AddToCart': 796, 'purchase': 461, 'PURCHASE': 153, 'Purchase': 139, 'checkout': 129
- **category**: 'Phones and Accessories': 9456, 'Groceries': 7290, 'Appliances': 7275, 'Fashion': 7071, 'phones & accessories': 36, 'Phones and accessories': 33, 'fashion': 30, 'Groceries ': 29, 'PHONES AND ACCESSORIES': 26
- **currency**: 'GHS': 30882, 'GHp': 364
- **device**: 'android': 15768, 'desktop': 5210, 'mobile_web': 5177, 'ios': 5091
- **city**: 'Accra': 6198, 'Cape Coast': 3231, 'Ho': 3182, 'Lagos': 3172, 'Kumasi': 3148, 'Tema': 3146, 'Sunyani': 3051, 'Takoradi': 3030, 'Tamale': 3018, 'Accra, Greater Accra': 13, 'Tema, Greater Accra': 11, 'Takoradi, Greater Accra': 9, 'Lagos, Greater Accra': 8, 'Ho, Greater Accra': 7, 'Cape Coast, Greater Accra': 7
- **bad event_time**: '0000-00-00 00:00:00': 29, '2026-13-45 99:99:99': 21, '': 19, 'not_a_date': 19
- **bad unit_price**: '': 41, 'null': 35, 'N/A': 33
- **odd unit_price**: 'GHS 240.00': 49, '1,240.00': 40
- **bad quantity**: '-1': 61, '-2': 60, '0': 51
- **ab_variant value**: 'A': 276, '': 266, 'B': 264
- **row widths**: {4: 21, 5: 15, 6: 12, 7: 16, 8: 19, 9: 12, 10: 15, 11: 8, 12: 46751, 13: 806}

## Products and prices
- catalogue (product_ids seen 5+ times): 26 products, ids 9001-9026
- product_ids seen fewer than 5 times (not in catalogue): 94 ids, 94 rows, e.g. ['50016', '50023', '50282', '50345', '50507', '50631', '50726', '50741']
- products seen with more than one price at face value: 0
- catalogue products seen under more than one category: 23
- rows whose category was spelled unusually, checked against the product's usual category:
    - 'Groceries ': WRONG category (product is really Appliances): 10
    - 'Groceries ': WRONG category (product is really Fashion): 6
    - 'Groceries ': WRONG category (product is really Phones and Accessories): 7
    - 'Groceries ': same category, only spelled differently: 6
    - 'PHONES AND ACCESSORIES': WRONG category (product is really Appliances): 3
    - 'PHONES AND ACCESSORIES': WRONG category (product is really Fashion): 9
    - 'PHONES AND ACCESSORIES': WRONG category (product is really Groceries): 4
    - 'PHONES AND ACCESSORIES': same category, only spelled differently: 10
    - 'Phones and accessories': WRONG category (product is really Appliances): 9
    - 'Phones and accessories': WRONG category (product is really Fashion): 7
    - 'Phones and accessories': WRONG category (product is really Groceries): 8
    - 'Phones and accessories': same category, only spelled differently: 9
    - 'fashion': WRONG category (product is really Appliances): 4
    - 'fashion': WRONG category (product is really Groceries): 7
    - 'fashion': WRONG category (product is really Phones and Accessories): 11
    - 'fashion': same category, only spelled differently: 7
    - 'phones & accessories': WRONG category (product is really Appliances): 7
    - 'phones & accessories': WRONG category (product is really Fashion): 9
    - 'phones & accessories': WRONG category (product is really Groceries): 8
    - 'phones & accessories': same category, only spelled differently: 12
- odd prices checked against the product's usual price:
    - currency_prefix / GHS: does NOT match catalogue price: 46
    - currency_prefix / GHS: product unknown: 1
    - currency_prefix / GHp: does NOT match catalogue price: 2
    - plain / GHp: matches catalogue price: 356
    - plain / GHp: product unknown: 3
    - thousands_separator / GHS: does NOT match catalogue price: 40

## Purchase revenue: what a naive load would report
- naive (event_type == 'purchase' exactly, price at face value, no dedupe): 705 purchases, GHS 2,288,484.54
- corrected (all purchase spellings, GHp / 100, duplicates removed, bad rows out): 868 purchases, GHS 1,896,194.49
- naive is off by GHS 392,290.05 (+20.7%)

_Both are diagnostics, not the Finance figure. The pipeline's own count is what has to match Finance._

## Is checkout a purchase?
_First-seen rows only: exact copies and reused event_ids skipped, as are rows with fewer than 12 fields, a blank session_id or an unparseable event_time._

Quantity distribution (raw value: rows):
- **PURCHASE** (152 rows): '1': 119, '2': 22, '3': 8, '5': 3
- **Purchase** (138 rows): '-1': 1, '1': 96, '2': 29, '3': 11, '5': 1
- **checkout** (128 rows): '-2': 1, '0': 1, '1': 100, '2': 18, '3': 6, '5': 2
- **purchase** (461 rows): '-2': 2, '-1': 1, '1': 332, '2': 69, '3': 45, '5': 12
- **add_to_cart (all spellings)** (4,038 rows): '-2': 8, '-1': 6, '0': 8, '1': 2,953, '2': 689, '3': 289, '5': 85
- **view (all spellings)** (26,115 rows): '-2': 49, '-1': 53, '0': 41, '1': 25,972

- sessions: 11,999
- sessions containing 'checkout' AND another purchase spelling: 0
- purchase-type events per session: 0: 11,120, 1: 879

Add-to-cart (any spelling) earlier in the same session, by event_time:
| purchase spelling | events | add-to-cart strictly earlier | only at the same time | none earlier |
| --- | ---: | ---: | ---: | ---: |
| checkout | 128 | 109 (85.2%) | 0 (0.0%) | 19 (14.8%) |
| other purchase spellings | 751 | 592 (78.8%) | 10 (1.3%) | 149 (19.8%) |

## Revenue impact of each problem, one at a time
_Corrected baseline: duplicates removed (exact row or seen event_id), all purchase spellings via EVENT_TYPE_MAP, GHp / 100, quantity > 0, valid event_time, plain numeric prices only. Each line changes ONE of those rules._

- corrected baseline: 867 purchases, GHS 1,895,954.49

| change | revenue (GHS) | difference (GHS) | % difference | purchases | count difference |
| --- | ---: | ---: | ---: | ---: | ---: |
| no dedupe | 2,824,445.12 | +928,490.63 | +48.97% | 1,312 | +445 |
| GHp taken at face value | 5,124,983.04 | +3,229,028.55 | +170.31% | 867 | +0 |
| only the exact spelling 'purchase' | 1,014,679.52 | -881,274.97 | -46.48% | 454 | -413 |
| junk-format prices accepted ('GHS 240.00', '1,240.00') | 1,896,194.49 | +240.00 | +0.01% | 868 | +1 |
| quantity <= 0 accepted | 1,875,242.07 | -20,712.42 | -1.09% | 873 | +6 |

