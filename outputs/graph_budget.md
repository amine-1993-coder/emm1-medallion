# Neo4j size budget (computed in DuckDB before loading)

| kind   | label     |     n |
|:-------|:----------|------:|
| rel    | PAIRED    | 15000 |
| rel    | ANNOTATED | 15000 |
| node   | Caption   | 14142 |
| rel    | FROM      | 67384 |
| rel    | FOR       | 15000 |
| rel    | RETRIEVED | 54816 |
| node   | Judgment  | 15000 |
| node   | Source    |     5 |
| node   | Shape3D   | 28996 |
| node   | Image     | 38388 |

Total nodes: 96,531 (AuraDB Free cap 200,000)
Total relationships: 167,200 (cap 400,000; target ~200,000)
