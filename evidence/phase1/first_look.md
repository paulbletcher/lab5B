# First look: /opt/kloudkart/landing
_generated 2026-12-18 13:10:59 UTC. No rules applied: this only describes what is there._

## Files
- files: 600, data rows (lines after any header): 47,675
- files whose first line is NOT a header: 11
- distinct header lines:
    - (579 files) event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city
    - (10 files) event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city,ab_variant
- files whose content exactly matches another file: 200
- fields per row: {4: 21, 5: 15, 6: 12, 7: 16, 8: 19, 9: 12, 10: 15, 11: 8, 12: 46751, 13: 806}

## 1. event_id
- values present: 47,675 rows (0 rows too short to have it)
- blank: 0 (0.0%)
- distinct values: 31,324
- looks like an identifier (too many shapes to list); lengths: {15: 47675}; first two characters: {'e-': 47675}
- values that appear more than once: 16,085
- most common: 'e-5f4612de6d5a8': 4, 'e-55ddf4a0b3679': 4, 'e-dc6735ed2fd42': 4, 'e-5feb2a2014c44': 4, 'e-faa0b92c85812': 4, 'e-2c0a9bcfbae9c': 4, 'e-612d433de9a7a': 4, 'e-382d847021020': 4

## 2. event_time
- values present: 47,675 rows (0 rows too short to have it)
- blank: 29 (0.1%)
- distinct values: 4,553
- distinct shapes: 6; most common: '9999-99-99 99:99:99': 38058, '9999-99-99A99:99:99+99:99': 6169, '9999999999999': 2609, '99/99/9999 99:99': 783, '': 29, 'a_a_a': 27
- most common: '2026-12-18 11:49:41': 72, '2026-12-18 11:47:56': 70, '2026-12-18 11:48:32': 66, '2026-12-18 11:52:54': 66, '18/12/2026 11:54': 66, '2026-12-18 11:54:46': 66, '2026-12-18 11:46:52': 64, '2026-12-18 11:46:56': 64
- values with a RARE shape: '', 'not_a_date'

## 3. session_id
- values present: 47,675 rows (0 rows too short to have it)
- blank: 184 (0.4%)
- distinct values: 12,010
- looks like an identifier (too many shapes to list); lengths: {0: 184, 12: 47491}; first two characters: {'s-': 47491, '': 184}
- values that appear more than once: 10,843
- most common: '': 184, 's-0bb724fbab': 20, 's-d8140d8332': 18, 's-2313994e6b': 18, 's-edc106f8dc': 16, 's-b2f70f867b': 16, 's-2d28ed7836': 16, 's-42cb78aa79': 16

## 4. customer_id
- values present: 47,675 rows (0 rows too short to have it)
- blank: 20,042 (42.0%)
- distinct values: 6,665
- distinct shapes: 2; most common: 'a-999999': 27633, '': 20042
- most common: '': 20042, 'c-102064': 22, 'c-194220': 19, 'c-143572': 18, 'c-138639': 18, 'c-160265': 18, 'c-180679': 18, 'c-146984': 17

## 5. product_id
- values present: 47,654 rows (21 rows too short to have it)
- blank: 190 (0.4%)
- distinct values: 122
- numeric: 100.0% of non-blank values; min 9001, median 9014, max 59891
- distinct shapes: 3; most common: '9999': 47321, '': 190, '99999': 143
- most common: '9021': 1949, '9010': 1944, '9023': 1911, '9001': 1907, '9007': 1894, '9009': 1884, '9020': 1877, '9022': 1876

## 6. category
- values present: 47,639 rows (36 rows too short to have it)
- blank: 0 (0.0%)
- distinct values: 9
- values with leading/trailing spaces: 'Groceries '
- distinct shapes: 6; most common: 'Aa': 33088, 'Aa a Aa': 14358, 'a & a': 57, 'Aa a a': 53, 'a': 44, 'A A A': 39
- every value: 'Phones and Accessories': 14358, 'Groceries': 11151, 'Appliances': 11116, 'Fashion': 10772, 'phones & accessories': 57, 'Phones and accessories': 53, 'Groceries ': 49, 'fashion': 44, 'PHONES AND ACCESSORIES': 39

## 7. event_type
- values present: 47,627 rows (48 rows too short to have it)
- blank: 0 (0.0%)
- distinct values: 11
- distinct shapes: 7; most common: 'a': 20699, 'a_a': 8115, 'Aa': 6964, 'A_A': 6724, 'a_a_a': 3675, 'AaAaAa': 1230, 'A': 220
- every value: 'view': 19790, 'product_view': 6786, 'View': 6754, 'PAGE_VIEW': 6724, 'add_to_cart': 3675, 'cart_add': 1329, 'AddToCart': 1230, 'purchase': 710, 'PURCHASE': 220, 'Purchase': 210, 'checkout': 199

## 8. quantity
- values present: 47,611 rows (64 rows too short to have it)
- blank: 0 (0.0%)
- distinct values: 7
- numeric: 100.0% of non-blank values; min -2, median 1, max 5
- zero or negative: '-1': 100, '-2': 93, '0': 75
- distinct shapes: 2; most common: '9': 47418, '-9': 193
- every value: '1': 45350, '2': 1285, '3': 555, '5': 153, '-1': 100, '-2': 93, '0': 75

## 9. unit_price
- values present: 47,592 rows (83 rows too short to have it)
- blank: 64 (0.1%)
- distinct values: 57
- numeric: 99.5% of non-blank values; min 42.09, median 680.72, max 608335
- NOT numeric: 'GHS 240.00': 74, '1,240.00': 56, 'null': 51, 'N/A': 47
- distinct shapes: 11; most common: '999.99': 23271, '9999.99': 21645, '99.99': 1844, '99999': 279, '999999': 228, 'A 999.99': 74, '': 64, '9,999.99': 56
- most common: '115.93': 1931, '1987.63': 1919, '2458.68': 1893, '1033.50': 1879, '283.55': 1875, '171.18': 1871, '2245.47': 1864, '274.83': 1855
- values with a RARE shape: '4209', 'N/A'

## 10. currency
- values present: 47,580 rows (95 rows too short to have it)
- blank: 0 (0.0%)
- distinct values: 2
- distinct shapes: 2; most common: 'A': 47036, 'Aa': 544
- every value: 'GHS': 47036, 'GHp': 544

## 11. device
- values present: 47,565 rows (110 rows too short to have it)
- blank: 0 (0.0%)
- distinct values: 4
- distinct shapes: 2; most common: 'a': 39773, 'a_a': 7792
- every value: 'android': 23984, 'desktop': 7914, 'ios': 7875, 'mobile_web': 7792

## 12. city
- values present: 47,557 rows (118 rows too short to have it)
- blank: 0 (0.0%)
- distinct values: 18
- distinct shapes: 4; most common: 'Aa': 42553, 'Aa Aa': 4894, 'Aa, Aa Aa': 98, 'Aa Aa, Aa Aa': 12
- every value: 'Accra': 9542, 'Cape Coast': 4894, 'Ho': 4888, 'Kumasi': 4818, 'Lagos': 4781, 'Tema': 4710, 'Sunyani': 4649, 'Tamale': 4583, 'Takoradi': 4582, 'Accra, Greater Accra': 21, 'Tema, Greater Accra': 18, 'Takoradi, Greater Accra': 15, 'Lagos, Greater Accra': 12, 'Cape Coast, Greater Accra': 12, 'Ho, Greater Accra': 9, 'Tamale, Greater Accra': 9, 'Sunyani, Greater Accra': 7, 'Kumasi, Greater Accra': 7

## 13. extra column 13
- values present: 806 rows (46,869 rows too short to have it)
- blank: 266 (33.0%)
- distinct values: 3
- distinct shapes: 2; most common: 'A': 540, '': 266
- every value: 'A': 276, '': 266, 'B': 264

## What to do with this
Write down every column where something looks odd: unexpected blanks, several spellings of one thing, several shapes of one kind of value, numbers that cannot be right. Then run the full profile to measure them.
