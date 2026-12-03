import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from loguru import logger

from config import Settings
from order_store import MemoryOrderStore
from protocol import TraderSessionStatus
from tap_session import (
    ORDER_TYPE_LIMIT,
    SIDE_BUY,
    SIDE_SELL,
    NativeTapSession,
    TapTradeApi,
    TapUnavailableError,
    _trading_day_from_timestamp,
)


SYMBOL = "COMEX:F:GC:2608"


def test_trading_day_supports_tap_timestamp_formats():
    assert _trading_day_from_timestamp("2026-07-28 10:31:05.456") == "20260728"
    assert _trading_day_from_timestamp("260728103105.456") == "20260728"


class FakeMdApi:
    def __init__(self, session):
        self.session = session
        self.calls = []
        self.subscriptions = []
        self.unsubscriptions = []
        self.closed = False

    def init(self):
        self.calls.append("init")

    def setTapQuoteAPIDataPath(self, path):
        self.calls.append(("path", path))

    def setTapQuoteAPILogLevel(self, level):
        self.calls.append(("log_level", level))

    def createTapQuoteAPI(self, request, mode):
        self.calls.append(("create", request, mode))

    def setHostAddress(self, host, port):
        self.calls.append(("host", host, port))

    def login(self, request):
        self.calls.append(("login", request))
        self.session.on_md_login(0, {})
        self.session.on_md_ready()

    def subscribeQuote(self, request):
        self.subscriptions.append(request)

    def unsubscribeQuote(self, request):
        self.unsubscriptions.append(request)

    def disconnect(self):
        self.closed = True

    def exit(self):
        self.closed = True


class FakeTdApi:
    def __init__(self, session):
        self.session = session
        self.calls = []
        self.cancel_requests = []
        self.insert_requests = []
        self.closed = False
        self.next_order = 1

    def init(self):
        self.calls.append("init")

    def createITapTradeAPI(self, request, mode):
        self.calls.append(("create", request, mode))

    def setHostAddress(self, host, port):
        self.calls.append(("host", host, port))

    def login(self, request):
        self.calls.append(("login", request))
        self.session.on_td_login(0, {})
        self.session.on_td_ready(0)

    def qryAccount(self, request):
        self.calls.append(("qryAccount", request))
        self.session.on_account_response(
            1,
            0,
            "Y",
            {"AccountNo": "TAP-ACCOUNT"},
        )

    def qryFund(self, request):
        self.calls.append(("qryFund", request))
        self.session.on_fund_response(
            2,
            0,
            "Y",
            {
                "AccountNo": "TAP-ACCOUNT",
                "CurrencyGroupNo": "HKFE",
                "Balance": 100_000,
                "Available": 97_500,
                "FrozenMargin": 2_500,
                "CurrencyNo": "USD",
            },
        )

    def qryPositionSummary(self, request):
        self.calls.append(("qryPositionSummary", request))
        self.session.on_position_response(
            3,
            0,
            "Y",
            {
                "AccountNo": "TAP-ACCOUNT",
                "ExchangeNo": "COMEX",
                "CommodityType": "F",
                "CommodityNo": "GC",
                "ContractNo": "2608",
                "MatchSide": SIDE_BUY,
                "PositionQty": 2,
                "HisPositionQty": 1,
            },
        )

    def qryOrder(self, request):
        self.calls.append(("qryOrder", request))
        self.session.on_order_response(4, 0, "Y", {})

    def insertOrder(self, request):
        self.insert_requests.append(request)
        native_id = f"NATIVE-{self.next_order}".encode()
        self.next_order += 1
        return 0, 10, native_id

    def cancelOrder(self, request):
        self.cancel_requests.append(request)

    def disconnect(self):
        self.closed = True

    def exit(self):
        self.closed = True


class FakeRejectedTdApi(FakeTdApi):
    def insertOrder(self, request):
        self.insert_requests.append(request)
        return 42, 10, b""


def make_settings(tmp_path: Path) -> Settings:
    return Settings(
        md_host="md.example",
        md_port=10001,
        md_user_id="md-user",
        md_password="md-password",
        md_auth_code="md-auth",
        td_host="td.example",
        td_port=10002,
        td_user_id="td-user",
        td_password="td-password",
        td_auth_code="td-auth",
        initial_symbols=[SYMBOL],
        tap_data_path=tmp_path / "tap-flow",
        query_timeout_seconds=0.5,
        reconnect_max_attempts=0,
    )


@pytest.fixture
def native_session(tmp_path):
    published = []
    session = NativeTapSession(
        make_settings(tmp_path),
        lambda topic, event, data: published.append((topic, event, data)),
        md_factory=FakeMdApi,
        td_factory=FakeTdApi,
        native_available=True,
    )
    try:
        yield session, published
    finally:
        session.close()


def test_connect_runs_native_login_and_initial_snapshot_chain(native_session):
    session, published = native_session

    assert session.connect(0.5)
    assert session.is_ready()
    assert session.status()["initial_sync_ready"] is True
    assert session.account_no == "TAP-ACCOUNT"
    assert session.query_account(60)["available"] == 97_500
    assert session.query_positions(60) == [
        {
            "account_id": "TAP-ACCOUNT",
            "symbol": SYMBOL,
            "direction": "BUY",
            "volume": 2,
            "yesterday_volume": 1,
        }
    ]
    assert any(topic == "account.TAP-ACCOUNT" for topic, _, _ in published)
    assert any(topic == "positions.TAP-ACCOUNT" for topic, _, _ in published)


def position_summary(
    exchange: str,
    commodity: str,
    *,
    side: str = SIDE_BUY,
    qty: int = 1,
    **contracts: str | None,
) -> dict:
    row = {
        "AccountNo": "TAP-ACCOUNT",
        "ExchangeNo": exchange,
        "CommodityType": "F",
        "CommodityNo": commodity,
        "MatchSide": side,
        "PositionQty": qty,
        "HisPositionQty": 0,
    }
    for field, value in contracts.items():
        if value is not None:
            row[field] = value
    return row


def test_lme_future_blank_contract_no_fills_3m(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()

    # qryPositionSummary rows as seen in production. ContractNo is blank and
    # ContractNo1 is absent; the Huatai client shows these as rolling 3M.
    copper = {
        "AccountNo": "P001191A",
        "CallOrPutFlag": "N",
        "CommodityNo": "CA",
        "CommodityType": "F",
        "ContractNo": "",
        "ExchangeNo": "LME",
        "HisPositionQty": 2,
        "MatchSide": "S",
        "PositionPrice": 12432.25,
        "PositionQty": 4,
        "StrikePrice": "",
    }
    nickel = {
        "AccountNo": "P001191A",
        "CallOrPutFlag": "N",
        "CommodityNo": "NI",
        "CommodityType": "F",
        "ContractNo": "",
        "ExchangeNo": "LME",
        "HisPositionQty": 1,
        "MatchSide": "S",
        "PositionPrice": 15830.0,
        "PositionQty": 1,
        "StrikePrice": "",
    }
    missing_contract = {
        "AccountNo": "P001191A",
        "CommodityNo": "CA",
        "CommodityType": "F",
        "ExchangeNo": "LME",
        "MatchSide": SIDE_BUY,
        "PositionQty": 7,
        "HisPositionQty": 0,
    }
    assert "ContractNo1" not in copper
    assert "ContractNo1" not in nickel
    assert "ContractNo" not in missing_contract
    session.on_position_response(3, 0, "N", copper)
    session.on_position_response(3, 0, "Y", nickel)
    session.on_position(missing_contract)

    positions = [
        item[2]
        for item in published
        if item[0] == "positions.P001191A" and item[1] == "position"
    ]
    assert positions == [
        {
            "account_id": "P001191A",
            "symbol": "LME:F:CA:3M",
            "direction": "SELL",
            "volume": 4,
            "yesterday_volume": 2,
        },
        {
            "account_id": "P001191A",
            "symbol": "LME:F:NI:3M",
            "direction": "SELL",
            "volume": 1,
            "yesterday_volume": 1,
        },
        {
            "account_id": "P001191A",
            "symbol": "LME:F:CA:3M",
            "direction": "BUY",
            "volume": 7,
            "yesterday_volume": 0,
        },
    ]
    assert not any(
        item[1] == "error" and item[2]["code"] == "unknown_symbol"
        for item in published
    )
    cached = {
        (item["symbol"], item["direction"]): item
        for item in session.query_positions(60)
    }
    assert cached[("LME:F:CA:3M", "SELL")]["volume"] == 4
    assert cached[("LME:F:CA:3M", "SELL")]["yesterday_volume"] == 2
    assert cached[("LME:F:NI:3M", "SELL")]["volume"] == 1
    assert cached[("LME:F:NI:3M", "SELL")]["yesterday_volume"] == 1
    assert cached[("LME:F:CA:3M", "BUY")]["volume"] == 7
    assert cached[(SYMBOL, "BUY")]["volume"] == 2
    assert copper["ContractNo"] == ""
    assert "ContractNo" not in missing_contract


def test_lme_future_keeps_explicit_contract_no(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()

    session.on_position_response(
        3,
        0,
        "Y",
        position_summary(
            "LME",
            "CA",
            side=SIDE_SELL,
            qty=3,
            ContractNo="2512",
            ContractNo1="3M",
        ),
    )

    positions = [
        item[2]
        for item in published
        if item[0] == "positions.TAP-ACCOUNT" and item[1] == "position"
    ]
    assert [(item["symbol"], item["direction"], item["volume"]) for item in positions] == [
        ("LME:F:CA:2512", "SELL", 3),
    ]
    assert not any(item[1] == "error" for item in published)


def _dumped(data: dict) -> str:
    return json.dumps(data, default=str, ensure_ascii=False, sort_keys=True)


def test_blank_contract_outside_lme_futures_is_dropped(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()
    before = {
        key: dict(value) for key, value in session._position_cache.items()
    }
    # ContractNo1 is present and must not be used. 3M is only for LME futures.
    comex = position_summary(
        "COMEX",
        "GC",
        ContractNo="",
        ContractNo1="3M",
    )
    lme_option = position_summary("LME", "CA", qty=2, ContractNo="")
    lme_option["CommodityType"] = "O"
    logged: list[tuple[str, str]] = []
    sink_id = logger.add(
        lambda message: logged.append(
            (message.record["level"].name, message.record["message"])
        )
    )
    try:
        session.on_position_response(3, 0, "N", comex)
        session.on_position(lme_option)
    finally:
        logger.remove(sink_id)

    assert session._position_cache == before
    errors = [item[2] for item in published if item[1] == "error"]
    assert [item["code"] for item in errors] == ["unknown_symbol", "unknown_symbol"]
    assert [item["message"] for item in errors] == [
        "cannot resolve TAP symbol from COMEX:GC:",
        "cannot resolve TAP symbol from LME:CA:",
    ]
    assert all("details" not in item for item in errors)
    comex_json = _dumped(comex)
    option_json = _dumped(lme_option)
    assert logged == [
        ("ERROR", "TAP error unknown_symbol: cannot resolve TAP symbol from COMEX:GC:"),
        ("ERROR", f"TAP error unknown_symbol: position data={comex_json}"),
        ("ERROR", "TAP error unknown_symbol: cannot resolve TAP symbol from LME:CA:"),
        ("ERROR", f"TAP error unknown_symbol: position data={option_json}"),
    ]
    assert '"ContractNo": ""' in comex_json
    assert '"ContractNo1": "3M"' in comex_json
    assert '"CommodityType": "O"' in option_json
    assert comex["ContractNo"] == ""
    assert not any(item[1] == "position" for item in published)


def test_position_summary_callback_logs_raw_dict_at_debug(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()
    api = SimpleNamespace(session=session)
    resolved = position_summary(
        "LME",
        "CA",
        qty=2,
        ContractNo="3M",
    )
    unresolved = position_summary(
        "COMEX",
        "SI",
        qty=4,
        ContractNo="",
        ContractNo1="3M",
        CallOrPutFlag="",
    )
    logged: list[tuple[str, str]] = []
    sink_id = logger.add(
        lambda message: logged.append(
            (message.record["level"].name, message.record["message"])
        )
    )
    try:
        TapTradeApi.onRspQryPositionSummary(api, 9, 0, "N", resolved)
        TapTradeApi.onRspQryPositionSummary(api, 9, 0, "Y", unresolved)
    finally:
        logger.remove(sink_id)

    resolved_json = _dumped(resolved)
    unresolved_json = _dumped(unresolved)
    assert (
        "DEBUG",
        f"OnRspQryPositionSummary session=9 errorCode=0 isLast=N data={resolved_json}",
    ) in logged
    assert (
        "DEBUG",
        f"OnRspQryPositionSummary session=9 errorCode=0 isLast=Y data={unresolved_json}",
    ) in logged
    assert (
        "ERROR",
        f"TAP error unknown_symbol: position data={unresolved_json}",
    ) in logged
    assert '"CallOrPutFlag": ""' in unresolved_json
    assert not any(
        level == "ERROR" and resolved_json in message for level, message in logged
    )
    errors = [item[2] for item in published if item[1] == "error"]
    assert [item["message"] for item in errors] == [
        "cannot resolve TAP symbol from COMEX:SI:",
    ]
    positions = [
        item[2]
        for item in published
        if item[0] == "positions.TAP-ACCOUNT" and item[1] == "position"
    ]
    assert [(item["symbol"], item["volume"]) for item in positions] == [
        ("LME:F:CA:3M", 2),
    ]
    cached = {
        (item["symbol"], item["direction"]): item
        for item in session.query_positions(60)
    }
    assert cached[("LME:F:CA:3M", "BUY")]["volume"] == 2
    assert ("COMEX:F:SI:3M", "BUY") not in cached


def test_unresolved_order_does_not_log_position_payload(native_session):
    session, _published = native_session
    assert session.connect(0.5)
    logged: list[str] = []
    sink_id = logger.add(lambda message: logged.append(message.record["message"]))
    try:
        session.on_order(
            {
                "ErrorCode": 0,
                "AccountNo": "TAP-ACCOUNT",
                "ClientOrderNo": "NATIVE-9",
                "OrderNo": "ORDER-9",
                "ServerFlag": "S",
                "ExchangeNo": "LME",
                "CommodityType": "F",
                "CommodityNo": "CA",
                "ContractNo": "",
                "OrderSide": SIDE_BUY,
                "OrderPrice": 9000,
                "OrderQty": 1,
                "OrderMatchQty": 0,
                "OrderState": "0",
            }
        )
    finally:
        logger.remove(sink_id)

    assert any(
        message == "TAP error unknown_symbol: cannot resolve TAP symbol from LME:CA:"
        for message in logged
    )
    assert not any("position data=" in message for message in logged)


def test_monthly_position_contract_no_is_unchanged(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()

    session.on_position_response(
        3,
        0,
        "N",
        position_summary(
            "COMEX",
            "GC",
            qty=4,
            ContractNo="2702",
            ContractNo1="3M",
        ),
    )
    session.on_position_response(
        3,
        0,
        "Y",
        position_summary(
            "SGX",
            "FEF",
            side=SIDE_SELL,
            qty=6,
            ContractNo="2703",
        ),
    )

    positions = [
        item[2]
        for item in published
        if item[0] == "positions.TAP-ACCOUNT" and item[1] == "position"
    ]
    assert [(item["symbol"], item["direction"], item["volume"]) for item in positions] == [
        ("COMEX:F:GC:2702", "BUY", 4),
        ("SGX:F:FEF:2703", "SELL", 6),
    ]
    assert not any(item[1] == "error" for item in published)


@pytest.mark.parametrize("last_data", [
    {"CurrencyGroupNo": "OTHER", "CurrencyNo": "HKD", "MarketEquity": 99},
    {"CurrencyGroupNo": "OTHER", "CurrencyNo": "USD", "MarketEquity": 99},
    {},
    None,
])
def test_fund_query_completes_after_filtered_or_empty_last_row(
    native_session, monkeypatch, last_data,
):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()
    # Exercise the real native callback without constructing a native SDK API.
    api = SimpleNamespace(session=session)

    def reply(_request):
        TapTradeApi.onRspQryFund(api, 10, 0, "N", {
            "AccountNo": "TAP-ACCOUNT",
            "CurrencyGroupNo": "HKFE",
            "CurrencyNo": "USD",
            "MarketEquity": 1234,
            "Available": 1200,
        })
        assert not session._account_query_event.is_set()
        TapTradeApi.onRspQryFund(api, 10, 0, "Y", last_data)

    monkeypatch.setattr(session.td_api, "qryFund", reply)
    account = session.query_account()
    assert account["balance"] == 1234
    assert account["currency"] == "USD"
    assert session._account_query_event.is_set()
    assert len([item for item in published if item[1] == "account"]) == 1


@pytest.mark.parametrize("error_data", [
    {"CurrencyGroupNo": "OTHER", "CurrencyNo": "HKD"},
    {},
    None,
])
def test_fund_query_error_releases_waiter_without_publishing(
    native_session, monkeypatch, error_data,
):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()
    previous_account = dict(session._account_cache)
    api = SimpleNamespace(session=session)

    def reply(_request):
        # Error handling must not depend on either data selection or isLast.
        TapTradeApi.onRspQryFund(api, 11, 42, "N", error_data)

    monkeypatch.setattr(session.td_api, "qryFund", reply)
    with pytest.raises(RuntimeError, match="42"):
        session.query_account()
    assert session._account_query_event.is_set()
    assert session._account_cache == previous_account
    assert not any(item[1] == "account" for item in published)


def test_filtered_fund_last_row_advances_initial_snapshot_chain(native_session):
    session, published = native_session
    assert session.connect(0.5)
    session.initial_sync_event.clear()
    session._account_query_event.clear()
    session.td_api.calls.clear()
    published.clear()
    api = SimpleNamespace(session=session)

    TapTradeApi.onRspQryFund(api, 12, 0, "Y", {
        "CurrencyGroupNo": "HKFE", "CurrencyNo": "HKD",
    })

    assert session._account_query_event.is_set()
    assert session.initial_sync_event.is_set()
    assert ("qryPositionSummary", {}) in session.td_api.calls
    assert not any(item[1] == "account" for item in published)


def test_fund_query_uses_hkfe_usd_not_other_residual_rows(
    native_session, monkeypatch,
):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()
    api = SimpleNamespace(session=session)

    def reply(_request):
        TapTradeApi.onRspQryFund(api, 210, 0, "N", {
            "AccountNo": "P001191A",
            "CurrencyGroupNo": "HKFE",
            "CurrencyNo": "USD",
            "MarketEquity": 500000.0,
            "Available": 500000.0,
        })
        TapTradeApi.onRspQryFund(api, 210, 0, "N", {
            "AccountNo": "P001191A",
            "CurrencyGroupNo": "OTHER",
            "CurrencyNo": "CNH",
            "MarketEquity": -2059.99999999964,
            "Available": -135379.99999999965,
        })
        TapTradeApi.onRspQryFund(api, 210, 0, "Y", {
            "AccountNo": "P001191A",
            "CurrencyGroupNo": "OTHER",
            "CurrencyNo": "USD",
            "MarketEquity": -256.00000000017917,
            "Available": -222934.72000000023,
        })

    monkeypatch.setattr(session.td_api, "qryFund", reply)
    account = session.query_account()
    assert account["balance"] == 500000.0
    assert account["available"] == 500000.0
    assert account["currency"] == "USD"
    assert account["account_id"] == "P001191A"
    TapTradeApi.onRtnFund(api, {
        "AccountNo": "P001191A",
        "CurrencyGroupNo": "OTHER",
        "CurrencyNo": "USD",
        "MarketEquity": -256.0,
        "Available": -222934.72,
    })
    assert session._account_cache["balance"] == 500000.0
    assert session._account_cache["available"] == 500000.0


def test_qry_fund_returns_all_currency_group_rows(native_session, monkeypatch):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()
    api = SimpleNamespace(session=session)

    def reply(_request):
        TapTradeApi.onRspQryFund(api, 210, 0, "N", {
            "AccountNo": "P001191A",
            "CurrencyGroupNo": "HKFE",
            "CurrencyNo": "USD",
            "MarketEquity": 500000.0,
            "Equity": 490000.0,
            "Available": 500000.0,
            "TradeRate": 1.0,
        })
        TapTradeApi.onRspQryFund(api, 210, 0, "N", {
            "AccountNo": "P001191A",
            "CurrencyGroupNo": "OTHER",
            "CurrencyNo": "CNH",
            "MarketEquity": -2059.99999999964,
            "Equity": -2059.99999999964,
            "Available": -135379.99999999965,
            "TradeRate": 0.15004,
        })
        TapTradeApi.onRspQryFund(api, 210, 0, "Y", {
            "AccountNo": "P001191A",
            "CurrencyGroupNo": "OTHER",
            "CurrencyNo": "USD",
            "MarketEquity": -256.00000000017917,
            "Equity": -256.00000000017917,
            "Available": -222934.72000000023,
            "TradeRate": 1.0,
        })

    monkeypatch.setattr(session.td_api, "qryFund", reply)
    result = session.query_fund()
    assert result["account_id"] == "P001191A"
    funds = {(row["currency_group"], row["currency"]): row for row in result["funds"]}
    assert funds[("HKFE", "USD")]["market_equity"] == 500000.0
    assert funds[("HKFE", "USD")]["equity"] == 490000.0
    assert funds[("OTHER", "CNH")]["equity"] == -2059.99999999964
    assert funds[("OTHER", "CNH")]["trade_rate"] == 0.15004
    assert funds[("OTHER", "USD")]["available"] == -222934.72000000023
    # get_account snapshot is unchanged: still HKFE/USD only.
    assert session.query_account(60)["balance"] == 500000.0


def test_td_only_connect_skips_md_api(tmp_path):
    config = make_settings(tmp_path)
    config.enable_md = False
    config.initial_symbols = []
    session = NativeTapSession(
        config,
        lambda *_args: None,
        md_factory=lambda _session: pytest.fail("MD API must not be created"),
        td_factory=FakeTdApi,
        native_available=True,
    )
    try:
        assert session.connect(0.5)
        assert session.md_api is None
        assert session.is_ready()
        assert session.status()["md_enabled"] is False
        with pytest.raises(RuntimeError, match="TAP_ENABLE_MD=false"):
            session.subscribe_market_data([SYMBOL])
    finally:
        session.close()


def test_td_ready_notification_code_is_not_treated_as_error(tmp_path):
    class NonzeroReadyTdApi(FakeTdApi):
        def login(self, request):
            self.calls.append(("login", request))
            self.session.on_td_login(0, {})
            self.session.on_td_ready(-4)

    session = NativeTapSession(
        make_settings(tmp_path),
        lambda *_args: None,
        md_factory=FakeMdApi,
        td_factory=NonzeroReadyTdApi,
        native_available=True,
    )
    try:
        assert session.connect(0.5)
        assert session.status()["td_ready"] is True
        assert session.status()["initial_sync_ready"] is True
    finally:
        session.close()


def test_quote_is_converted_to_protocol_event(native_session):
    session, published = native_session
    assert session.connect(0.5)

    session.on_quote(
        {
            "ExchangeNo": "COMEX",
            "CommodityType": "F",
            "CommodityNo": "GC",
            "ContractNo1": "2608",
            "QLastPrice": 2400.5,
            "QTotalQty": 1024,
            "QPositionQty": 50,
            "QLimitUpPrice": 2500,
            "QLimitDownPrice": 2300,
            "QBidPrice": [2400.4],
            "QBidQty": [3],
            "QAskPrice": [2400.6],
            "QAskQty": [4],
            "DateTimeStamp": "2026-07-28 10:30:01.123",
        }
    )

    topic, event, tick = published[-1]
    assert topic == f"marketdata.TAP.{SYMBOL}"
    assert event == "marketdata"
    assert tick["symbol"] == SYMBOL
    assert tick["last_price"] == 2400.5
    assert tick["bid_volume_1"] == 3
    assert isinstance(tick["exchange_timestamp"], int)


def test_subscribe_response_publishes_initial_quote_snapshot(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()

    session.on_subscribe_response(
        1,
        0,
        "Y",
        {
            "ExchangeNo": "LME",
            "CommodityType": "F",
            "CommodityNo": "NI",
            "ContractNo1": "3M",
            "QLastPrice": 15_000,
            "QTotalQty": 10,
            "QBidPrice": [14_995],
            "QBidQty": [1],
            "QAskPrice": [15_005],
            "QAskQty": [2],
            "DateTimeStamp": "2026-07-29 01:30:00.000",
        },
    )

    topic, event, tick = published[-1]
    assert topic == "marketdata.TAP.LME:F:NI:3M"
    assert event == "marketdata"
    assert tick["last_price"] == 15_000


def test_subscribe_and_unsubscribe_use_canonical_tap_request(native_session):
    session, _ = native_session
    assert session.connect(0.5)
    session.md_api.subscriptions.clear()

    session.subscribe_market_data(["COMEX:F:GC:2610"])
    session.unsubscribe_market_data(["COMEX:F:GC:2610"])

    assert session.md_api.subscriptions == [
        {
            "ExchangeNo": "COMEX",
            "CommodityType": "F",
            "CommodityNo": "GC",
            "ContractNo1": "2610",
            "CallOrPutFlag1": "N",
            "CallOrPutFlag2": "N",
        }
    ]
    assert session.md_api.unsubscriptions[0]["ContractNo1"] == "2610"


def test_place_order_is_idempotent_and_cancel_waits_for_order_mapping(
    native_session,
):
    session, published = native_session
    assert session.connect(0.5)
    request = {
        "client_id": "engine-01",
        "strategy_id": "gc-arb",
        "client_order_id": "gc-arb-1",
        "symbol": SYMBOL,
        "direction": "BUY",
        "price": 2400.5,
        "volume": 1,
    }

    first = session.place_order(request)
    duplicate = session.place_order(request)
    assert first["tap_client_order_no"] == "NATIVE-1"
    assert first["message"] == ""
    assert duplicate["duplicate"] is True
    assert duplicate["message"] == ""
    assert len(session.td_api.insert_requests) == 1
    assert session.td_api.insert_requests[0]["OrderType"] == ORDER_TYPE_LIMIT

    pending = session.cancel_order(request)
    assert pending["pending"] is True
    assert session.td_api.cancel_requests == []

    session.on_order(
        {
            "ErrorCode": 0,
            "AccountNo": "TAP-ACCOUNT",
            "ClientOrderNo": "NATIVE-1",
            "OrderNo": "ORDER-1",
            "ServerFlag": "S",
            "ExchangeNo": "COMEX",
            "CommodityType": "F",
            "CommodityNo": "GC",
            "ContractNo": "2608",
            "OrderSide": SIDE_BUY,
            "OrderPrice": 2400.5,
            "OrderQty": 1,
            "OrderMatchQty": 0,
            "OrderState": "0",
        }
    )

    assert session.td_api.cancel_requests == [
        {"OrderNo": "ORDER-1", "ServerFlag": "S"}
    ]
    account_order_events = [
        item for item in published if item[0] == "orders.TAP-ACCOUNT"
    ]
    strategy_order_events = [
        item for item in published if item[0] == "orders.TAP-ACCOUNT.gc-arb"
    ]
    assert account_order_events[-1][2]["client_order_id"] == "gc-arb-1"
    assert strategy_order_events


def test_failed_order_duplicate_returns_failure_message(tmp_path):
    request = {
        "client_id": "engine-01",
        "strategy_id": "gc-arb",
        "client_order_id": "gc-arb-failed-1",
        "symbol": SYMBOL,
        "direction": "BUY",
        "price": 2400.5,
        "volume": 1,
    }
    session = NativeTapSession(
        make_settings(tmp_path),
        lambda *_args: None,
        md_factory=FakeMdApi,
        td_factory=FakeRejectedTdApi,
        native_available=True,
    )
    try:
        assert session.connect(0.5)
        with pytest.raises(RuntimeError, match="TAP insertOrder failed: 42"):
            session.place_order(request)

        duplicate = session.place_order(request)
        assert duplicate["accepted"] is True
        assert duplicate["duplicate"] is True
        assert duplicate["status"] == "SUBMIT_FAILED"
        assert duplicate["message"] == "TAP insertOrder failed: 42"
    finally:
        session.close()


class FakeGbkOrderTdApi(FakeTdApi):
    def insertOrder(self, request):
        self.insert_requests.append(request)
        return 0, 10, b"\xe2r5WVs"


class FakeRejectedGbkOrderTdApi(FakeTdApi):
    def insertOrder(self, request):
        self.insert_requests.append(request)
        return 42, 10, b"\xe2r5WVs"


def test_place_order_decodes_gbk_client_order_no(tmp_path):
    request = {
        "client_id": "engine-01",
        "strategy_id": "gc-arb",
        "client_order_id": "gc-arb-gbk-1",
        "symbol": SYMBOL,
        "direction": "BUY",
        "price": 2400.5,
        "volume": 1,
    }
    session = NativeTapSession(
        make_settings(tmp_path),
        lambda *_args: None,
        md_factory=FakeMdApi,
        td_factory=FakeGbkOrderTdApi,
        native_available=True,
    )
    try:
        assert session.connect(0.5)
        result = session.place_order(request)
        assert result["accepted"] is True
        assert result["tap_client_order_no"] == b"\xe2r5WVs".decode("gbk")
    finally:
        session.close()


def test_failed_insert_skips_order_id_decode(tmp_path):
    request = {
        "client_id": "engine-01",
        "strategy_id": "gc-arb",
        "client_order_id": "gc-arb-gbk-failed-1",
        "symbol": SYMBOL,
        "direction": "BUY",
        "price": 2400.5,
        "volume": 1,
    }
    session = NativeTapSession(
        make_settings(tmp_path),
        lambda *_args: None,
        md_factory=FakeMdApi,
        td_factory=FakeRejectedGbkOrderTdApi,
        native_available=True,
    )
    try:
        assert session.connect(0.5)
        with pytest.raises(RuntimeError, match="TAP insertOrder failed: 42"):
            session.place_order(request)
    finally:
        session.close()


def test_fill_uses_order_identity_and_publishes_strategy_topic(native_session):
    session, published = native_session
    assert session.connect(0.5)
    request = {
        "client_id": "engine-01",
        "strategy_id": "gc-arb",
        "client_order_id": "gc-arb-2",
        "symbol": SYMBOL,
        "direction": "BUY",
        "price": 2400.5,
        "volume": 1,
    }
    session.place_order(request)
    session.on_order(
        {
            "ErrorCode": 0,
            "AccountNo": "TAP-ACCOUNT",
            "ClientOrderNo": "NATIVE-1",
            "OrderNo": "ORDER-2",
            "ServerFlag": "S",
            "ExchangeNo": "COMEX",
            "CommodityType": "F",
            "CommodityNo": "GC",
            "ContractNo": "2608",
            "OrderSide": SIDE_BUY,
            "OrderPrice": 2400.5,
            "OrderQty": 1,
            "OrderMatchQty": 1,
            "OrderState": "4",
        }
    )
    fill = {
        "AccountNo": "TAP-ACCOUNT",
        "OrderNo": "ORDER-2",
        "MatchNo": "MATCH-1",
        "ExchangeNo": "COMEX",
        "CommodityType": "F",
        "CommodityNo": "GC",
        "ContractNo": "2608",
        "MatchSide": SIDE_BUY,
        "MatchPrice": 2400.5,
        "MatchQty": 1,
        "MatchDateTime": "2026-07-28 10:31:05.456",
    }
    session.on_fill(fill)

    strategy_trades = [
        data
        for topic, event, data in published
        if topic == "trades.TAP-ACCOUNT.gc-arb" and event == "trade"
    ]
    first = strategy_trades[-1]
    assert first["client_order_id"] == "gc-arb-2"
    assert "offset" not in first
    assert first["event_id"].startswith("trade:tap:")
    assert first["gateway_name"] == "TAP"
    assert first["account_id"] == "TAP-ACCOUNT"
    assert first["trading_day"] == "20260728"
    assert first["exchange"] == "COMEX"
    assert first["trade_id"] == "MATCH-1"
    assert first["order_id"] == "ORDER-2"

    session.on_fill(fill)
    session.on_fill({**fill, "MatchNo": "MATCH-2"})
    strategy_trades = [
        data
        for topic, event, data in published
        if topic == "trades.TAP-ACCOUNT.gc-arb" and event == "trade"
    ]
    assert strategy_trades[-2]["event_id"] == first["event_id"]
    assert strategy_trades[-1]["event_id"] != first["event_id"]


def test_persistent_store_restores_idempotency_and_cancel_mapping(tmp_path):
    store = MemoryOrderStore()
    store.persistent = True
    request = {
        "client_id": "engine-01",
        "strategy_id": "gc-arb",
        "client_order_id": "gc-arb-restart-1",
        "symbol": SYMBOL,
        "direction": "BUY",
        "price": 2400.5,
        "volume": 1,
    }
    first = NativeTapSession(
        make_settings(tmp_path),
        lambda *_args: None,
        md_factory=FakeMdApi,
        td_factory=FakeTdApi,
        native_available=True,
        order_store=store,
    )
    assert first.connect(0.5)
    first.place_order(request)
    first.on_order(
        {
            "ErrorCode": 0,
            "AccountNo": "TAP-ACCOUNT",
            "ClientOrderNo": "NATIVE-1",
            "OrderNo": "ORDER-RESTART-1",
            "ServerFlag": "S",
            "ExchangeNo": "COMEX",
            "CommodityType": "F",
            "CommodityNo": "GC",
            "ContractNo": "2608",
            "OrderSide": SIDE_BUY,
            "OrderPrice": 2400.5,
            "OrderQty": 1,
            "OrderMatchQty": 0,
            "OrderState": "0",
        }
    )
    first.close()

    restored = NativeTapSession(
        make_settings(tmp_path),
        lambda *_args: None,
        md_factory=FakeMdApi,
        td_factory=FakeTdApi,
        native_available=True,
        order_store=store,
    )
    try:
        assert restored.connect(0.5)
        duplicate = restored.place_order(request)
        assert duplicate["duplicate"] is True
        assert duplicate["tap_client_order_no"] == "NATIVE-1"
        assert duplicate["message"] == ""
        assert restored.td_api.insert_requests == []
        assert restored.status()["order_mapping_persistent"] is True

        cancelled = restored.cancel_order(request)
        assert cancelled["pending"] is False
        assert restored.td_api.cancel_requests == [
            {"OrderNo": "ORDER-RESTART-1", "ServerFlag": "S"}
        ]
    finally:
        restored.close()


def test_unavailable_native_library_fails_before_connecting(tmp_path):
    session = NativeTapSession(
        make_settings(tmp_path),
        lambda *_args: None,
        native_available=False,
    )
    with pytest.raises(TapUnavailableError, match="unavailable"):
        session.connect(0.1)


def _status_events(published):
    return [
        data
        for topic, event, data in published
        if topic == "status.TAP" and event == "status"
    ]


def test_td_disconnect_publishes_named_trader_session_status(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()

    session.on_disconnect("TD", 1001)

    status = _status_events(published)[-1]
    assert status["status"] == TraderSessionStatus.TD_DISCONNECTED.value
    assert status["td_ready"] is False
    assert "TD disconnected" in status["reason"]


def test_md_disconnect_uses_md_status_not_td(native_session):
    session, published = native_session
    assert session.connect(0.5)
    published.clear()

    session.on_disconnect("MD", "network")

    status = _status_events(published)[-1]
    assert status["status"] == TraderSessionStatus.MD_DISCONNECTED.value
    assert status["status"] != TraderSessionStatus.TD_DISCONNECTED.value
    assert status["md_ready"] is False


def test_td_login_failure_publishes_td_login_or_auth_status(tmp_path):
    class BadPasswordTdApi(FakeTdApi):
        def login(self, request):
            self.session.on_td_login(10008, {})

    class BadAuthTdApi(FakeTdApi):
        def login(self, request):
            self.session.on_td_login(-14, {})

    for factory, expected in (
        (BadPasswordTdApi, TraderSessionStatus.TD_LOGIN_FAILED),
        (BadAuthTdApi, TraderSessionStatus.TD_AUTH_FAILED),
    ):
        published = []
        session = NativeTapSession(
            make_settings(tmp_path),
            lambda topic, event, data: published.append((topic, event, data)),
            md_factory=FakeMdApi,
            td_factory=factory,
            native_available=True,
        )
        try:
            session.connect(0.5)
            status = _status_events(published)[-1]
            assert status["status"] == expected.value
        finally:
            session.close()


def test_connected_status_omits_named_session_status(native_session):
    session, published = native_session
    assert session.connect(0.5)

    connected = [
        data
        for topic, event, data in published
        if topic == "status.TAP" and data.get("reason") == "connected"
    ]
    assert connected
    assert "status" not in connected[-1]
