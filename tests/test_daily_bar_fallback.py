"""Unit tests for clients/daily_bar_fallback.py."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch

import requests
import responses

from clients.daily_bar_fallback import (
    DailyBarFallbackClient,
    FallbackDailyBar,
    _parse_float,
    _parse_int,
    issuer_lookup_symbol,
)


def _make_client(**kwargs) -> DailyBarFallbackClient:
    return DailyBarFallbackClient(timeout=1, **kwargs)


def _nasdaq_url(symbol: str) -> str:
    return f"https://api.nasdaq.com/api/quote/{symbol}/historical"


def _yahoo_url(symbol: str) -> str:
    return f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"


def _yahoo_payload(*, timestamp: int = 1773052200) -> dict:
    return {
        "chart": {
            "result": [{
                "meta": {"exchangeTimezoneName": "America/New_York"},
                "timestamp": [timestamp],
                "indicators": {"quote": [{
                    "open": [10.0], "high": [11.0], "low": [9.0],
                    "close": [10.5], "volume": [1000],
                }]},
            }],
            "error": None,
        }
    }


def _nasdaq_payload(symbol: str, row: dict | None, *, asset_class: str = "stocks", rcode: int = 200) -> dict:
    rows = [] if row is None else [row]
    return {
        "data": {
            "symbol": symbol,
            "assetClass": asset_class,
            "totalRecords": len(rows),
            "tradesTable": {"rows": rows},
        },
        "message": None,
        "status": {"rCode": rcode, "bCodeMessage": None, "developerMessage": None},
    }


class TestIssuerLookup:
    def test_transition_uses_successor_only_on_effective_date(self):
        assert issuer_lookup_symbol("INDV", date(2026, 11, 2)) == "INDV"
        assert issuer_lookup_symbol("INDV", date(2026, 11, 3)) == "SUPN"


class TestLifecycle:
    def test_session_headers(self):
        client = _make_client()
        assert client._session.headers["User-Agent"] == "market-data-warehouse/1.0"
        assert "application/json" in client._session.headers["Accept"]
        client.close()

    def test_context_manager(self):
        with _make_client() as client:
            assert isinstance(client, DailyBarFallbackClient)


class TestGetDailyBar:
    @responses.activate
    def test_returns_nasdaq_stock_bar(self):
        responses.add(
            responses.GET,
            _nasdaq_url("AAPL"),
            json=_nasdaq_payload(
                "AAPL",
                {
                    "date": "03/09/2026",
                    "close": "$259.88",
                    "volume": "38,218,530",
                    "open": "$255.69",
                    "high": "$261.15",
                    "low": "$253.6805",
                },
            ),
            status=200,
        )

        with _make_client() as client:
            bar = client.get_daily_bar("AAPL", __import__("datetime").date(2026, 3, 9))

        assert bar == FallbackDailyBar(
            trade_date=__import__("datetime").date(2026, 3, 9),
            open=255.69,
            high=261.15,
            low=253.6805,
            close=259.88,
            volume=38218530,
            source="nasdaq:stocks",
        )
        assert bar.date == "2026-03-09"

    @responses.activate
    def test_falls_back_to_nasdaq_etf_when_stock_lookup_has_no_row(self):
        responses.add(
            responses.GET,
            _nasdaq_url("SPY"),
            json=_nasdaq_payload("SPY", None),
            status=200,
        )
        responses.add(
            responses.GET,
            _nasdaq_url("SPY"),
            json=_nasdaq_payload(
                "SPY",
                {
                    "date": "03/09/2026",
                    "close": "$585.12",
                    "volume": "80,000,000",
                    "open": "$580.00",
                    "high": "$586.00",
                    "low": "$579.50",
                },
                asset_class="etf",
            ),
            status=200,
        )

        with _make_client() as client:
            bar = client.get_daily_bar("SPY", __import__("datetime").date(2026, 3, 9))

        assert bar is not None
        assert bar.source == "nasdaq:etf"

        responses.add(responses.GET, _nasdaq_url("HUCK"), json=_nasdaq_payload("HUCK", None), status=200)
        responses.add(responses.GET, _nasdaq_url("HUCK"), json=_nasdaq_payload("HUCK", {
            "date": "03/09/2026", "close": "$10.5", "volume": "1000",
            "open": "$10", "high": "$11", "low": "$9",
        }, asset_class="etf"), status=200)
        with _make_client() as client:
            alias_bar = client.get_daily_bar("DOMO", date(2026, 3, 9))
        assert alias_bar is not None
        assert alias_bar.source == "nasdaq:etf"

    @responses.activate
    def test_falls_back_to_stooq_after_nasdaq_miss(self):
        responses.add(
            responses.GET,
            _nasdaq_url("KO"),
            json=_nasdaq_payload("KO", None, rcode=400),
            status=200,
        )
        responses.add(
            responses.GET,
            _nasdaq_url("KO"),
            json=_nasdaq_payload("KO", None, asset_class="etf", rcode=400),
            status=200,
        )
        responses.add(
            responses.GET,
            "https://stooq.com/q/d/l/",
            body=(
                "Date,Open,High,Low,Close,Volume\n"
                "2026-03-09,76.62,78.07,76.53,77.80,18554043\n"
            ),
            status=200,
        )

        with _make_client() as client:
            bar = client.get_daily_bar("KO", __import__("datetime").date(2026, 3, 9))

        assert bar is not None
        assert bar.source == "stooq:us"
        assert bar.close == 77.8

    @responses.activate
    def test_falls_back_to_stooq_when_nasdaq_data_is_null(self):
        null_payload = {"data": None, "message": None, "status": None}
        responses.add(responses.GET, _nasdaq_url("BH.A"), json=null_payload, status=200)
        responses.add(responses.GET, _nasdaq_url("BH.A"), json=null_payload, status=200)
        responses.add(
            responses.GET,
            "https://stooq.com/q/d/l/",
            body="Date,Open,High,Low,Close,Volume\n",
            status=200,
        )
        responses.add(responses.GET, _yahoo_url("BH-A"), json=_yahoo_payload(), status=200)

        with _make_client(min_interval_seconds=0) as client:
            bar = client.get_daily_bar("BH.A", date(2026, 3, 9))
            cached_bar = client.get_daily_bar("BH.A", date(2026, 3, 9))

        assert bar is not None
        assert bar == cached_bar
        assert bar.source == "yahoo:chart"
        assert bar.trade_date == date(2026, 3, 9)
        assert len(responses.calls) == 4

    @responses.activate
    def test_returns_none_when_all_providers_miss(self):
        responses.add(responses.GET, _nasdaq_url("MISS"), status=404)
        responses.add(responses.GET, _nasdaq_url("MISS"), status=404)
        responses.add(
            responses.GET,
            "https://stooq.com/q/d/l/",
            body="Date,Open,High,Low,Close,Volume\n2026-03-06,1,2,1,2,3\n",
            status=200,
        )

        with _make_client() as client:
            bar = client.get_daily_bar("MISS", __import__("datetime").date(2026, 3, 9))

        assert bar is None

    @responses.activate
    def test_fetch_daily_bar_alias(self):
        responses.add(
            responses.GET,
            _nasdaq_url("EB"),
            json=_nasdaq_payload(
                "EB",
                {
                    "date": "03/09/2026",
                    "close": "$4.51",
                    "volume": "19,592,190",
                    "open": "$4.49",
                    "high": "$4.51",
                    "low": "$4.49",
                },
            ),
            status=200,
        )

        with _make_client() as client:
            bar = client.fetch_daily_bar("EB", __import__("datetime").date(2026, 3, 9))

        assert bar is not None
        assert bar.source == "nasdaq:stocks"

    @responses.activate
    def test_nasdaq_skips_nonmatching_row_date(self):
        responses.add(
            responses.GET,
            _nasdaq_url("AAPL"),
            json=_nasdaq_payload(
                "AAPL",
                {
                    "date": "03/06/2026",
                    "close": "$259.88",
                    "volume": "38,218,530",
                    "open": "$255.69",
                    "high": "$261.15",
                    "low": "$253.6805",
                },
            ),
            status=200,
        )
        responses.add(
            responses.GET,
            _nasdaq_url("AAPL"),
            json=_nasdaq_payload("AAPL", None, asset_class="etf", rcode=400),
            status=200,
        )
        responses.add(
            responses.GET,
            "https://stooq.com/q/d/l/",
            body="Date,Open,High,Low,Close,Volume\n",
            status=200,
        )

        with _make_client() as client:
            bar = client.get_daily_bar("AAPL", __import__("datetime").date(2026, 3, 9))

        assert bar is None

    @responses.activate
    def test_nasdaq_ignores_malformed_rows_and_accepts_a_later_valid_row(self):
        payload = _nasdaq_payload("AAPL", None)
        payload["data"]["tradesTable"]["rows"] = [
            None,
            {
                "date": "03/09/2026",
                "close": "$259.88",
                "volume": "38,218,530",
                "open": "$255.69",
                "high": "$261.15",
                "low": "$253.6805",
            },
        ]
        responses.add(responses.GET, _nasdaq_url("AAPL"), json=payload, status=200)

        with _make_client() as client:
            bar = client._fetch_nasdaq_bar("AAPL", date(2026, 3, 9), "stocks")

        assert bar is not None
        assert bar.source == "nasdaq:stocks"

    @responses.activate
    def test_nasdaq_returns_none_when_rows_are_not_a_list(self):
        payload = _nasdaq_payload("BROKEN", None)
        payload["data"]["tradesTable"]["rows"] = {"unexpected": "mapping"}
        responses.add(responses.GET, _nasdaq_url("BROKEN"), json=payload, status=200)

        with _make_client() as client:
            bar = client._fetch_nasdaq_bar("BROKEN", date(2026, 3, 9), "stocks")

        assert bar is None

    @responses.activate
    def test_stooq_none_when_text_request_fails(self):
        responses.add(
            responses.GET,
            _nasdaq_url("AAPL"),
            json=_nasdaq_payload("AAPL", None, rcode=400),
            status=200,
        )
        responses.add(
            responses.GET,
            _nasdaq_url("AAPL"),
            json=_nasdaq_payload("AAPL", None, asset_class="etf", rcode=400),
            status=200,
        )
        responses.add(
            responses.GET,
            "https://stooq.com/q/d/l/",
            body=requests.exceptions.ConnectionError("down"),
        )

        with _make_client() as client:
            bar = client.get_daily_bar("AAPL", __import__("datetime").date(2026, 3, 9))

        assert bar is None


class TestYahooFallback:
    def test_returns_none_for_empty_chart_result(self):
        payload = {"chart": {"result": []}}
        with _make_client() as client:
            with patch.object(client, "_get_json", return_value=payload):
                assert client._fetch_yahoo_bar("AAPL", date(2026, 3, 9)) is None

    def test_returns_none_for_non_string_timezone(self):
        payload = _yahoo_payload()
        payload["chart"]["result"][0]["meta"]["exchangeTimezoneName"] = None
        with _make_client() as client:
            with patch.object(client, "_get_json", return_value=payload):
                assert client._fetch_yahoo_bar("AAPL", date(2026, 3, 9)) is None

    def test_returns_none_when_timezone_construction_fails(self):
        payload = _yahoo_payload()
        with (
            _make_client() as client,
            patch("clients.daily_bar_fallback.ZoneInfo", side_effect=ValueError("bad timezone")),
        ):
            with patch.object(client, "_get_json", return_value=payload):
                assert client._fetch_yahoo_bar("AAPL", date(2026, 3, 9)) is None

    def test_returns_none_when_timestamps_or_quote_are_not_usable(self):
        payload = _yahoo_payload()
        payload["chart"]["result"][0]["indicators"]["quote"] = []
        with _make_client() as client:
            with patch.object(client, "_get_json", return_value=payload):
                assert client._fetch_yahoo_bar("AAPL", date(2026, 3, 9)) is None

    def test_skips_invalid_and_nonmatching_timestamps(self):
        payload = _yahoo_payload()
        result = payload["chart"]["result"][0]
        result["timestamp"] = ["not-a-timestamp", 1773052200]
        with _make_client() as client:
            with patch.object(client, "_get_json", return_value=payload):
                assert client._fetch_yahoo_bar("AAPL", date(2026, 3, 10)) is None

    def test_make_bar_rejects_nonpositive_and_malformed_values(self):
        trade_date = date(2026, 3, 9)
        assert DailyBarFallbackClient._make_bar(
            trade_date, 0, 11, 9, 10, 1000, source="test"
        ) is None
        assert DailyBarFallbackClient._make_bar(
            trade_date, "not-a-number", 11, 9, 10, 1000, source="test"
        ) is None


class TestRequestHelpers:
    @responses.activate
    def test_get_json_returns_none_on_invalid_json(self):
        responses.add(
            responses.GET,
            _nasdaq_url("BROKEN"),
            body="not-json",
            status=200,
        )

        with _make_client() as client:
            payload = client._get_json(_nasdaq_url("BROKEN"), params={})

        assert payload is None

    @responses.activate
    def test_get_text_returns_none_on_request_error(self):
        responses.add(
            responses.GET,
            "https://stooq.com/q/d/l/",
            body=requests.exceptions.ConnectionError("down"),
        )

        with _make_client() as client:
            payload = client._get_text("https://stooq.com/q/d/l/", params={})

        assert payload is None

    @responses.activate
    def test_get_returns_none_with_negative_retries(self):
        with _make_client() as client:
            client._max_retries = -1
            payload = client._get(_nasdaq_url("AAPL"), params={}, provider_name="nasdaq")
        assert payload is None

    @responses.activate
    def test_get_retries_retryable_status(self):
        responses.add(
            responses.GET,
            _nasdaq_url("EB"),
            status=429,
            headers={"Retry-After": "0"},
        )
        responses.add(
            responses.GET,
            _nasdaq_url("EB"),
            json=_nasdaq_payload(
                "EB",
                {
                    "date": "03/09/2026",
                    "close": "$4.51",
                    "volume": "19,592,190",
                    "open": "$4.49",
                    "high": "$4.51",
                    "low": "$4.49",
                },
            ),
            status=200,
        )

        with _make_client() as client:
            client._max_retries = 1
            client._min_interval_seconds = 0
            with patch("clients.daily_bar_fallback.time.sleep") as mock_sleep:
                payload = client._get_json(
                    _nasdaq_url("EB"),
                    params={"assetclass": "stocks", "fromdate": "2026-03-09", "limit": 10},
                )

        assert payload is not None
        mock_sleep.assert_called_with(0.0)

    def test_sleep_backoff_invalid_retry_after_falls_back_to_default(self):
        response = requests.models.Response()
        response.headers["Retry-After"] = "not-a-number"

        with _make_client() as client, patch("clients.daily_bar_fallback.time.sleep") as mock_sleep:
            client._sleep_backoff(1, response)

        mock_sleep.assert_called_with(2.0)


class TestParseHelpers:
    def test_parse_float(self):
        assert _parse_float("$1,234.56") == 1234.56

    def test_parse_float_raises_on_missing_value(self):
        try:
            _parse_float(None)
        except ValueError as exc:
            assert "missing float field" in str(exc)
        else:  # pragma: no cover
            raise AssertionError("ValueError was not raised")

    def test_parse_int(self):
        assert _parse_int("1,234") == 1234

    def test_static_parse_integer_accepts_provider_missing_markers(self):
        assert DailyBarFallbackClient._parse_integer("N/A") == 0

    def test_parse_int_raises_on_missing_value(self):
        try:
            _parse_int(None)
        except ValueError as exc:
            assert "missing int field" in str(exc)
        else:  # pragma: no cover
            raise AssertionError("ValueError was not raised")

    def test_static_parse_decimal_raises_on_missing_value(self):
        try:
            DailyBarFallbackClient._parse_decimal(None)
        except ValueError as exc:
            assert "missing decimal field" in str(exc)
        else:  # pragma: no cover
            raise AssertionError("ValueError was not raised")

    def test_static_parse_integer_raises_on_missing_value(self):
        try:
            DailyBarFallbackClient._parse_integer(None)
        except ValueError as exc:
            assert "missing integer field" in str(exc)
        else:  # pragma: no cover
            raise AssertionError("ValueError was not raised")
