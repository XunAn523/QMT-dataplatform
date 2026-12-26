"""Independent read-only client for qmt-mock-check ... 4 external CHANNEL."""
import sys
import time
import qmt_consumer

reader = qmt_consumer.open(sys.argv[1])
messages = []
deadline = time.monotonic() + 20
try:
    while not reader.stats()["ended"] and time.monotonic() < deadline:
        messages.extend(reader.read_batch(32, 100_000))
finally:
    reader.close()
assert reader.stats()["closed"] and reader.stats()["ended"]
assert reader.try_read() is None
assert [x["sequence"] for x in messages] == list(range(1, 304))
assert [x["kind"] for x in messages] == ["start", "epoch"] + ["book"] * 300 + ["end"]
books = [m["book"] for m in messages[2:-1]]
assert len(set(b["symbol"] for b in books)) == 100
assert all(isinstance(b["book_sequence"], int) for b in books)
assert all(len(b["bids"]) <= 10 and len(b["asks"]) <= 10 for b in books)
assert any(b["bids"] and b["asks"] for b in books)
print(reader.stats())
