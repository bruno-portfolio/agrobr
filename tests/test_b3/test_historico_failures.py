from __future__ import annotations

from unittest.mock import AsyncMock, patch

import httpx
import pytest

from agrobr.b3 import api, client
from agrobr.exceptions import ParseError, SourceUnavailableError
from tests.test_b3.test_parser import _make_bvmf_xml, _make_nested_zip, _make_pric_rpt


@pytest.mark.asyncio
async def test_historico_all_days_failed_raises_with_last_cause():
    last = ParseError(source="b3", reason="layout", parser_version=1)
    source = AsyncMock(side_effect=[httpx.ConnectError("offline"), last])
    with (
        patch("agrobr.b3.api.ajustes", source),
        pytest.raises(SourceUnavailableError) as caught,
    ):
        await api.historico(contrato="boi", inicio="2026-09-03", fim="2026-09-04")
    assert caught.value.__cause__ is last
    assert "layout" in caught.value.last_error


@pytest.mark.asyncio
async def test_historico_malformed_xml_day_goes_to_failed_days():
    xml_ok = _make_bvmf_xml(_make_pric_rpt("BGIG25", trade_dt="2025-02-13"))
    xml_quebrado = _make_bvmf_xml(_make_pric_rpt("BGIG25", trade_dt="2025-02-14")).replace(
        b"</SctyId>", b"</TradDt>", 1
    )
    zips = {"13/02/2025": _make_nested_zip(xml_ok), "14/02/2025": _make_nested_zip(xml_quebrado)}

    async def fetch(data_str: str) -> tuple[bytes, str]:
        return zips[data_str], f"https://b3.test/{data_str}"

    with (
        patch.object(client, "fetch_ajustes_zip", side_effect=fetch),
        pytest.warns(UserWarning, match="2025-02-14"),
    ):
        df, meta = await api.historico(
            contrato="boi", inicio="2025-02-13", fim="2025-02-14", return_meta=True
        )
    assert df["data"].dt.date.astype(str).tolist() == ["2025-02-13"]
    failed = meta.source_details["coverage"]["failed_dates"]
    assert [(item["data"], item["error_type"]) for item in failed] == [("2025-02-14", "ParseError")]
