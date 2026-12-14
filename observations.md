# Advanced Spark Streaming - Observations

- Kafka sent the original JSON data, including broken records. Spark separated valid and invalid events.
- Invalid records showed a reason, such as missing device ID or temperature out of range.
- I used a 10-minute watermark to handle late events. Very late events may be ignored in window calculations.
- Tumbling windows counted events in separate 5-minute periods.
- Sliding windows used 5-minute periods every minute, so they overlapped.
- Session windows grouped activity by device. I tested 2-minute and 5-minute gaps - a longer gap can join more events into one session.
- Spark printed the results in micro-batches. I used `append` for valid/invalid events and `complete` for window counts.

The Kafka → Spark pipeline worked. I did not separately test dropping late events.
