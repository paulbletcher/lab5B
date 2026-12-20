# Phase 8 Step 6: every test suite on the empty, stopped system (no job running), 2026-12-20T22:12:03Z

| Suite | Tests | Result | File |
|---|---|---|---|
| test_cleaning.py | 48 | OK | test_cleaning.txt |
| test_batch.py | 29 | OK | test_batch.txt |
| test_config.py | 8 | OK | test_config.txt |
| test_settler.py | 10 | OK | test_settler.txt |
| test_writer.py | 27 | OK | test_writer.txt |
| test_reconcile.py | 32 | OK | test_reconcile.txt |
| test_status.py | 49 | OK | test_status.txt |
| test_freshness_alert.py | 32 | OK | test_freshness_alert.txt |
| test_cart_alert.py | 37 | OK | test_cart_alert.txt |
| test_writer_db.py | 16 | OK | test_writer_db.txt |
| test_rebuild_scoreboard.py | 4 | OK | test_rebuild_scoreboard.txt |
| test_cart_alert_db.py | 2 | OK | test_cart_alert_db.txt |
| scripts/test_db.ps1 (sql/tests/test_constraints.sql) | 13 | 13 passed, 0 failed | test_db_ps1.txt |

Python total: 294 tests in 12 suites, all OK; plus 13 SQL tests.
Tables after all tests: tables_after_tests.txt (the five tables 0; categories 5, product_catalog 26).
sql/checks/drill_window.sql on the empty tables: drill_window_empty.txt (exit code 0).
test_cart_alert_db.py sends 2 real emails to Mailpit per run, subject tagged [TEST 1999 <run id>].
