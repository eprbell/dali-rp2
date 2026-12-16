from pathlib import Path

import pytest
from rp2.plugin.country.us import US

from dali.intra_transaction import IntraTransaction
from dali.plugin.input.csv.ledger import InputPlugin


@pytest.mark.parametrize("status", [False, True])
def test_ledger_csv(tmp_path: Path, status: bool) -> None:
    csv_file = tmp_path / "operations.csv"
    header = "Status," if status else ""
    field = "Confirmed," if status else ""
    csv_file.write_text(
        f"Operation Date,{header}Currency Ticker,Operation Type,Operation Amount,Operation Fees,Operation Hash\n"
        f"2022-06-05T00:39:14.007Z,{field}BTC,IN,1.5,,tx1\n"
        f"2022-06-06T00:39:14.007Z,{field}BTC,OUT,1.0,0.01,tx2\n",
        encoding="utf-8",
    )

    received, sent = InputPlugin("Alice", "Wallet", str(csv_file)).load(US())
    assert isinstance(received, IntraTransaction)
    assert isinstance(sent, IntraTransaction)
    assert received.asset == sent.asset == "BTC"
    assert received.unique_id == "tx1"
    assert received.crypto_received == "1.5"
    assert sent.unique_id == "tx2"
    assert sent.crypto_sent == "1.01"
    assert sent.raw_data == csv_file.read_text(encoding="utf-8").splitlines()[2]
