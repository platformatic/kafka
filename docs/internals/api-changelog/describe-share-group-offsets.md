# DescribeShareGroupOffsets (API key 90)

Intended range: v0-v1.

| Version | Request                                                                    | Response                                               |
| ------- | -------------------------------------------------------------------------- | ------------------------------------------------------ |
| v1      | No wire-schema changes.                                                    | Adds the partition `lag`.                              |
| v0      | Initial share group topic-partition selection, or null for all the topics. | Initial per-partition start offsets and leader epochs. |
