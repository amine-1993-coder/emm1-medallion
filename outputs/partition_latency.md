# Cassandra read latency against partition size

| table          | partition_key                                    |   rows |   p50_ms |   p95_ms |
|:---------------|:-------------------------------------------------|-------:|---------:|---------:|
| issues_by_type | provenance.license_spelling_variant              |      2 |     39.7 |     54.3 |
| issues_by_type | conflicting_ratings.pair_rated_differently       |     93 |     42   |     54.9 |
| issues_by_type | retrieval_hub.item_retrieved_for_many_captions   |    191 |     75   |     90.5 |
| issues_by_type | duplicates.caption_repeated                      |   2472 |    245.6 |    368.1 |
| issues_by_type | referential_integrity.rating_caption_not_in_100m |   8991 |   1089.6 |   1667.1 |
| issues_by_type | referential_integrity.rating_item_not_in_100m    |  10113 |   1356.9 |   1539.3 |
| links_by_item  | image:1000007                                    |      1 |     43.3 |     59   |
| links_by_item  | image:1000177                                    |      2 |     39.1 |     49.6 |
| links_by_item  | image:1002020                                    |      5 |     42.9 |     52.6 |
| links_by_item  | image:1023561                                    |     10 |     38.2 |     49.9 |
| links_by_item  | points:101175                                    |     20 |     42.9 |     59.8 |
| links_by_item  | points:16415                                     |     50 |     43.3 |     49.6 |
| links_by_item  | points:371172                                    |    105 |     49.1 |     94   |
| links_by_item  | points:486341                                    |    150 |     76.9 |     91.6 |
| links_by_item  | points:409145                                    |    163 |     70.7 |     82.4 |
