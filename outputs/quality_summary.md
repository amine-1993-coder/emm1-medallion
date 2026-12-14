# Quality summary

## Issue counts by check and severity

| check_name            | issue_type                       | severity   |   issues |
|:----------------------|:---------------------------------|:-----------|---------:|
| conflicting_ratings   | pair_rated_differently           | warning    |       93 |
| coverage              | links_with_media                 | info       |        2 |
| coverage              | rated_pairs_in_links             | info       |        1 |
| coverage              | ratings_mapped_to_100m           | info       |        1 |
| duplicates            | caption_repeated                 | warning    |     2472 |
| duplicates            | image_exact_duplicate            | warning    |        1 |
| media_validity        | media_rejected                   | error      |        8 |
| media_validity        | media_not_in_items               | warning    |       13 |
| media_validity        | media_flagged                    | warning    |        9 |
| provenance            | license_spelling_variant         | warning    |        2 |
| referential_integrity | rating_item_not_in_100m          | warning    |    10113 |
| referential_integrity | rating_caption_not_in_100m       | warning    |     8991 |
| retrieval_hub         | item_retrieved_for_many_captions | warning    |      191 |

## Coverage

| issue_type             | detail                                                                                     |
|:-----------------------|:-------------------------------------------------------------------------------------------|
| links_with_media       | 0 of 20120295 image links (0.0%) point to an item in the media sample                      |
| links_with_media       | 17135 of 20120295 points links (0.085%) point to an item in the media sample               |
| rated_pairs_in_links   | 32485 of 234296 rated caption/item pairs (13.86%) appear as a machine link in ranks loaded |
| ratings_mapped_to_100m | 215493 of 234296 ratings have both caption and item in the 100M split                      |
