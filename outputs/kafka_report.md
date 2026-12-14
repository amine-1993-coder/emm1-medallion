# Kafka stream report

- sent to judgments.raw: 10,288
- accepted (judgments.clean): 10,000
- rejected (judgments.dlq): 288
- injected (injection log): 288
- genuine messages: 10,000

## Rejections by reason vs the injection log

| error_type    |   injected |   in_dlq | match   |
|:--------------|-----------:|---------:|:--------|
| duplicate     |         65 |       65 | True    |
| invalid_code  |         68 |       68 | True    |
| missing_field |         82 |       82 | True    |
| unknown_id    |         73 |       73 | True    |

## Sample rejected messages

- `missing_field`: missing field text_id
- `missing_field`: missing field text_id
- `missing_field`: missing field text_id
- `missing_field`: missing field text_id
- `missing_field`: missing field text_id
