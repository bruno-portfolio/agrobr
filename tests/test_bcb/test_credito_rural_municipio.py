from __future__ import annotations

import hashlib
import json
import warnings
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from agrobr import bcb, contracts
from agrobr.bcb import bigquery_client, client, models
from agrobr.exceptions import InvalidParameterError, ParseError, SourceUnavailableError
from agrobr.utils import time as time_utils

GOLDEN = Path(__file__).parents[1] / "golden_data" / "bcb" / "sicor_municipio_20261210"
MANIFESTO = json.loads((GOLDEN / "manifest.json").read_text(encoding="utf-8"))
RECURSOS = {recurso["file"]: recurso for recurso in MANIFESTO["resources"]}
SAFRA = "CusteioMunicipioProduto_5107925_2023_24.json"
SOJA = "CusteioMunicipioProduto_5107925_soja_2023_24.json"
CONTRATO = contracts.get_contract("bcb_credito_rural_municipio")


def corpo(nome: str) -> list[dict[str, Any]]:
    bruto = (GOLDEN / nome).read_bytes()
    assert hashlib.sha256(bruto).hexdigest() == RECURSOS[nome]["sha256"]
    return list(json.loads(bruto)["value"])


def servir(monkeypatch: pytest.MonkeyPatch, registros: list[dict[str, Any]]) -> AsyncMock:
    fetch = AsyncMock(return_value={"value": registros})
    monkeypatch.setattr(client, "_fetch_odata", fetch)
    return fetch


def somas_do_corpo(registros: list[dict[str, Any]], campo: str) -> dict[str, float]:
    somas: dict[str, float] = {}
    for registro in registros:
        produto = models.normalize_produto_sicor(registro["nomeProduto"])
        somas[produto] = somas.get(produto, 0.0) + registro[campo]
    return somas


async def test_municipio_registros_conferem_com_o_corpo(monkeypatch):
    registros = corpo(SAFRA)
    fetch = servir(monkeypatch, registros)

    df, meta = await bcb.credito_rural_municipio("Sorriso", safra="2023/24", return_meta=True)

    assert len(df) == 175
    assert df.columns.tolist() == CONTRATO.list_columns()
    for coluna, valor in (
        ("uf", "MT"),
        ("cod_municipio", 5107925),
        ("municipio", "SORRISO"),
        ("safra", "2023/24"),
        ("finalidade", "custeio"),
    ):
        assert df[coluna].unique().tolist() == [valor]
    assert sorted(df["produto"].unique()) == [
        "algodao",
        "aquisicao de insumos para fornecimento aos cooperados",
        "bovinos",
        "feijao",
        "galinaceos",
        "melao",
        "milho",
        "peixe",
        "soja",
        "suinos",
    ]
    for coluna, campo in (("valor", "VlCusteio"), ("area_financiada", "AreaCusteio")):
        obtido = df.groupby("produto")[coluna].sum().to_dict()
        assert obtido == pytest.approx(somas_do_corpo(registros, campo))
    por_ano = df.groupby("ano_emissao")["valor"].sum().to_dict()
    assert por_ano == pytest.approx({2023: 738927303.57, 2024: 450759073.48})
    chamada = fetch.await_args.kwargs
    assert chamada["endpoint"] == "CusteioMunicipioProduto"
    assert chamada["filters"] == ["codIbge eq '5107925'", client._safra_odata_filter(2023)]
    assert chamada["select"] is None
    assert meta.schema_version == meta.contract_version == "1.0"
    assert meta.selected_source == "bcb_odata"


async def test_municipio_com_produto_filtra_na_origem(monkeypatch):
    fetch = servir(monkeypatch, corpo(SOJA))

    df = await bcb.credito_rural_municipio(5107925, safra="2023/24", produto="soja")

    assert fetch.await_args.kwargs["filters"] == [
        "codIbge eq '5107925'",
        "nomeProduto eq '\"SOJA\"'",
        client._safra_odata_filter(2023),
    ]
    assert len(df) == 68
    assert df["produto"].unique().tolist() == ["soja"]
    assert df["cd_produto"].unique().tolist() == ["6720"]
    assert df["valor"].sum() == pytest.approx(538888233.54)
    assert df["area_financiada"].sum() == pytest.approx(113403.79)


@pytest.mark.parametrize(
    "municipio,uf,mensagem",
    [
        ("Sorrizo", None, "Município não encontrado"),
        (9999999, None, "inexistente"),
        ("São Domingos", None, "Município ambíguo"),
        (5107925, "SP", "não pertence à UF SP"),
        ("Sorriso", "XX", "UF inválida"),
    ],
)
async def test_municipio_invalido_recusa_antes_da_rede(monkeypatch, municipio, uf, mensagem):
    fetch = servir(monkeypatch, [])

    with pytest.raises(InvalidParameterError, match=mensagem):
        await bcb.credito_rural_municipio(municipio, uf=uf)

    fetch.assert_not_awaited()


@pytest.mark.parametrize("as_polars", [False, True])
async def test_municipio_sem_registro_devolve_o_vazio_do_contrato(monkeypatch, as_polars):
    if as_polars:
        pytest.importorskip("polars")
    servir(monkeypatch, [])

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        df = await bcb.credito_rural_municipio(
            5107925, safra="2023/24", produto="soja", as_polars=as_polars
        )

    assert len(df) == 0
    assert list(df.columns) == CONTRATO.list_columns()
    assert len(df.columns) == 18
    if not as_polars:
        assert df.dtypes.to_dict() == CONTRATO.empty_frame().dtypes.to_dict()


async def test_municipio_fonte_fora_sobe_sem_fallback(monkeypatch):
    erro = SourceUnavailableError(
        source="bcb", url=f"{client.BASE_URL}/CusteioMunicipioProduto", last_error="HTTP 500"
    )
    monkeypatch.setattr(client, "_fetch_odata", AsyncMock(side_effect=erro))
    bigquery = AsyncMock()
    monkeypatch.setattr(bigquery_client, "fetch_credito_rural_bigquery", bigquery)

    with pytest.raises(SourceUnavailableError) as levantado:
        await bcb.credito_rural_municipio(5107925, safra="2023/24")

    assert levantado.value is erro
    bigquery.assert_not_awaited()


async def test_municipio_corpo_sem_campo_levanta_parse_error(monkeypatch):
    registros = [
        {campo: valor for campo, valor in registro.items() if campo != "VlCusteio"}
        for registro in corpo(SAFRA)
    ]
    servir(monkeypatch, registros)

    with pytest.raises(ParseError, match=r"CusteioMunicipioProduto sem \['VlCusteio'\]"):
        await bcb.credito_rural_municipio(5107925, safra="2023/24")


async def test_municipio_safra_em_curso_avisa(monkeypatch):
    monkeypatch.setattr(time_utils, "utcnow_aware", lambda: datetime(2024, 3, 15, 12, tzinfo=UTC))
    servir(monkeypatch, corpo(SAFRA))

    with pytest.warns(UserWarning, match="^credito_rural_municipio: a safra 2023/24 está em curso"):
        _, meta = await bcb.credito_rural_municipio(5107925, safra="2023/24", return_meta=True)

    assert meta.source_details["safra_em_curso"] == "2023/24"
    assert meta.source_details["meses_cobertos"][0] == "2023-07"


async def test_municipio_descarta_registro_de_outro_municipio(monkeypatch):
    registros = corpo(SAFRA)
    servir(monkeypatch, [*registros, registros[0] | {"codIbge": "5103403", "Municipio": "CUIABA"}])

    df = await bcb.credito_rural_municipio(5107925, safra="2023/24")

    assert df["cod_municipio"].unique().tolist() == [5107925]
    assert len(df) == 175
