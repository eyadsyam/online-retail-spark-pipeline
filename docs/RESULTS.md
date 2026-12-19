# Results of a real run

These tables come from a full run of the pipeline, copied from `output/`, which is not in Git. Generated: 2026-12-19 00:02 UTC.
Run the pipeline to produce them again. Money is in pounds sterling.

## Output checks

| Output | Rows |
|---|---|
| Batch: clean sales (Parquet) | 372,906 |
| ML: customer segments | 4,287 |
| Streaming: hourly country sales | 135 |
| Streaming: live sales per segment | 5 |

## Batch: revenue per month

| year_month | revenue | orders | customers |
|---|---|---|---|
| 2010-12 | 561692.45 | 1392 | 884 |
| 2011-01 | 462400.0 | 979 | 739 |
| 2011-02 | 443063.51 | 991 | 757 |
| 2011-03 | 586548.66 | 1312 | 971 |
| 2011-04 | 456781.71 | 1134 | 849 |
| 2011-05 | 667053.85 | 1534 | 1052 |
| 2011-06 | 611770.4 | 1378 | 986 |
| 2011-07 | 591892.23 | 1321 | 946 |
| 2011-08 | 634750.79 | 1276 | 935 |
| 2011-09 | 939939.36 | 1743 | 1261 |
| 2011-10 | 1004617.29 | 1906 | 1359 |
| 2011-11 | 1142862.58 | 2643 | 1659 |

## Batch: top 10 countries

| Country | revenue | orders | avg_order_value |
|---|---|---|---|
| United Kingdom | 6576920.13 | 15822 | 415.68 |
| Netherlands | 273257.52 | 91 | 3002.83 |
| EIRE | 249045.24 | 248 | 1004.21 |
| Germany | 217470.51 | 436 | 498.79 |
| France | 198738.91 | 368 | 540.05 |
| Australia | 137124.05 | 53 | 2587.25 |
| Spain | 57565.76 | 87 | 661.68 |
| Switzerland | 55968.85 | 49 | 1142.22 |
| Belgium | 39628.96 | 94 | 421.58 |
| Sweden | 37869.83 | 35 | 1082.0 |

## Batch: top 10 products

| StockCode | description | units_sold | revenue |
|---|---|---|---|
| 22423 | REGENCY CAKESTAND 3 TIER | 11639 | 133818.07 |
| 85123A | WHITE HANGING HEART T-LIGHT HOLDER | 33438 | 91925.46 |
| 85099B | JUMBO BAG RED RETROSPOT | 44152 | 81482.36 |
| POST | POSTAGE | 2959 | 73872.01 |
| 47566 | PARTY BUNTING | 14993 | 67489.53 |
| 84879 | ASSORTED COLOUR BIRD ORNAMENT | 33960 | 54364.56 |
| 23084 | RABBIT NIGHT LIGHT | 23439 | 44313.64 |
| 79321 | CHILLI LIGHTS | 9149 | 43813.94 |
| M | Manual | 6028 | 40366.6 |
| 22086 | PAPER CHAIN KIT 50'S CHRISTMAS | 13832 | 37791.96 |

## Batch: busiest weekday and hour (first 10 rows)

| weekday | hour | orders | revenue |
|---|---|---|---|
| Thursday | 12 | 548 | 270762.79 |
| Thursday | 10 | 421 | 258645.59 |
| Tuesday | 11 | 385 | 252744.39 |
| Wednesday | 12 | 583 | 249048.01 |
| Wednesday | 10 | 423 | 233711.21 |
| Wednesday | 13 | 480 | 225901.32 |
| Thursday | 15 | 390 | 216773.17 |
| Tuesday | 12 | 502 | 212298.32 |
| Monday | 13 | 416 | 211227.45 |
| Tuesday | 10 | 375 | 210159.71 |

## Batch: top 10 customers

| CustomerID | Country | orders | revenue |
|---|---|---|---|
| 14646 | Netherlands | 70 | 268082.0 |
| 18102 | United Kingdom | 57 | 248171.76 |
| 17450 | United Kingdom | 44 | 188045.13 |
| 14911 | EIRE | 189 | 130187.75 |
| 12415 | Australia | 19 | 123806.88 |
| 14156 | EIRE | 55 | 114516.28 |
| 17511 | United Kingdom | 28 | 81177.06 |
| 16029 | United Kingdom | 60 | 70348.68 |
| 16684 | United Kingdom | 27 | 60518.14 |
| 13694 | United Kingdom | 47 | 60424.14 |

## Batch: cancellation rate by country (first 10 rows)

| Country | invoices | cancelled | cancel_rate_pct |
|---|---|---|---|
| Germany | 581 | 141 | 24.27 |
| EIRE | 348 | 70 | 20.11 |
| Belgium | 114 | 20 | 17.54 |
| France | 440 | 66 | 15.0 |
| United Kingdom | 22572 | 3246 | 14.38 |
| Spain | 102 | 14 | 13.73 |

## ML: silhouette for each k

| k | silhouette |
|---|---|
| 3 | 0.5927 |
| 4 | 0.5573 |
| 5 | 0.5373 |
| 6 | 0.4878 |

## ML: segment profile

| segment_id | customers | avg_recency_days | avg_orders | avg_spent | segment_name |
|---|---|---|---|---|---|
| 1 | 1256 | 30.3 | 9.6 | 5157.9 | VIP |
| 2 | 2029 | 52.1 | 2.0 | 610.6 | Regular |
| 0 | 1002 | 248.4 | 1.4 | 385.3 | At risk (inactive) |

## Streaming: live December revenue per segment

| segment_name | revenue | order_lines | units |
|---|---|---|---|
| VIP | 257257.27 | 11095 | 151615 |
| At risk (inactive) | 180466.73 | 1369 | 88059 |
| Guest (no customer id) | 120599.89 | 7807 | 26835 |
| Regular | 53409.33 | 3856 | 33101 |
| New customer | 27059.46 | 984 | 14638 |

## Streaming: best hourly windows

| window_start | window_end | Country | revenue | order_lines |
|---|---|---|---|---|
| 2011-12-09 09:00:00 | 2011-12-09 10:00:00 | United Kingdom | 171679.08 | 58 |
| 2011-12-05 17:00:00 | 2011-12-05 18:00:00 | United Kingdom | 26166.7 | 2035 |
| 2011-12-07 12:00:00 | 2011-12-07 13:00:00 | United Kingdom | 22117.02 | 415 |
| 2011-12-09 10:00:00 | 2011-12-09 11:00:00 | United Kingdom | 19095.84 | 1102 |
| 2011-12-08 09:00:00 | 2011-12-08 10:00:00 | United Kingdom | 18384.35 | 1563 |
| 2011-12-05 11:00:00 | 2011-12-05 12:00:00 | United Kingdom | 17036.17 | 752 |
| 2011-12-05 14:00:00 | 2011-12-05 15:00:00 | United Kingdom | 14744.65 | 574 |
| 2011-12-08 18:00:00 | 2011-12-08 19:00:00 | United Kingdom | 14620.64 | 114 |
| 2011-12-02 16:00:00 | 2011-12-02 17:00:00 | United Kingdom | 13002.73 | 851 |
| 2011-12-07 10:00:00 | 2011-12-07 11:00:00 | United Kingdom | 12933.37 | 356 |
