# Jane Street-Inspired Limit Order Book

Python limit order book and exchange simulation inspired by Jane Street's "How to Build an Exchange" Tech Talk by Brian Nigito, as well as my conversations with several employees when I visited the office to interview.

The implementation is an attempt to replicate the Tech Talk as closely as possible.

The book enforces the primer rules: bids sort high-to-low, asks sort low-to-high, equal prices use FIFO time priority, marketable orders trade at the resting order price, and partial remainders rest on the book.

How to run the tests:

```bash
python3 -m unittest discover -v
```

How to run a small demo:

```bash
python3 demo.py
```

How to run the live terminal view:

```bash
python3 live.py --layout ladder
```
