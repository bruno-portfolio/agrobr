from __future__ import annotations

import inspect
import io
import json
import random
import typing
from collections import Counter
from pathlib import Path

import pandas as pd
import pytest

from agrobr import constants, contracts
from agrobr.exceptions import InvalidParameterError, ParseError
from agrobr.normalize import encoding
from agrobr.zarc import _buffers, models, parser, query
from tests.helpers import zarc_csv

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("content", [b"", b"\xef\xbb\xbf", b"\n", b"<html>Failure</html>"])
def test_invalid_empty_or_non_csv_body(content):
    with pytest.raises(ParseError):
        parser.parse_tabua_risco(content)


def test_header_only_is_typed_empty():
    result = parser.parse_tabua_risco_bundle(zarc_csv([]))
    assert result.frame.empty
    assert result.frame[list(constants.ZARC_INTEGER_COLUMNS)].dtypes.eq("Int64").all()
    assert result.frame[list(constants.ZARC_STRING_COLUMNS)].dtypes.eq(pd.Series([""]).dtype).all()
    assert result.details["warnings"]


@pytest.mark.parametrize("change", ["missing", "extra", "duplicate"])
def test_invalid_header(change):
    columns = list(constants.ZARC_CSV_COLUMNS)
    if change == "missing":
        columns.remove("dec36")
    elif change == "extra":
        columns.append("future")
    else:
        columns[-1] = columns[-2]
    with pytest.raises(ParseError, match="Cabeçalho"):
        parser.parse_tabua_risco(zarc_csv(headers=columns))


def test_reordered_complete_header_preserves_values():
    normal = parser.parse_tabua_risco(zarc_csv([{"dec1": "20", "dec36": "50"}]))
    reordered = parser.parse_tabua_risco(
        zarc_csv(
            [{"dec1": "20", "dec36": "50"}], headers=list(reversed(constants.ZARC_CSV_COLUMNS))
        )
    )
    pd.testing.assert_frame_equal(normal, reordered)


@pytest.mark.parametrize("suffix", [b";extra", b'\n"unterminated', b"\n;\n"])
def test_bad_body_after_valid_record(suffix):
    with pytest.raises(ParseError):
        parser.parse_tabua_risco(zarc_csv().rstrip(b"\n") + suffix)


@pytest.mark.parametrize(
    "value",
    [
        " ",
        "NA",
        "NULL",
        "NaN",
        "inf",
        "-1",
        "20.0",
        "20,0",
        "2e1",
        "21",
        "60",
        "２０",
        "9223372036854775808",
    ],
)
def test_invalid_risk_outside_selected_uf(value):
    content = zarc_csv([{}, {"UF": "SP", "dec36": value}])
    with pytest.raises(ParseError, match="Registro 2.*dec36"):
        parser.parse_tabua_risco_bundle(content, query=query.build_query(uf="MT"))


@pytest.mark.parametrize(
    "field,value",
    [
        ("Cod_Solo", ""),
        ("Cod_Ciclo", ""),
        ("Cod_Solo", "4"),
        ("Cod_Ciclo", "23"),
        ("Cod_Solo", "1.5"),
        ("Cod_Cultura", ""),
        ("Cod_NM", "nan"),
        ("geocodigo", "123"),
        ("UF", "ZZ"),
        ("Nome_cultura", " "),
        ("Portaria", ""),
    ],
)
def test_invalid_dimension_outside_selected_uf(field, value):
    with pytest.raises(ParseError, match="Registro 2"):
        parser.parse_tabua_risco_bundle(
            zarc_csv([{}, {"UF": "SP", field: value}]), query=query.build_query(uf="MT")
        )


def test_risk_empty_zero_and_fifty_are_distinct():
    result = parser.parse_tabua_risco_bundle(zarc_csv([{"dec1": "", "dec2": "0", "dec3": "50"}]))
    assert pd.isna(result.frame.loc[0, "dec1"])
    assert result.frame.loc[0, "dec2"] == 0
    assert result.frame.loc[0, "dec3"] == 50
    assert result.details["risk_statistics"]["dec1"]["empty_count"] == 1
    assert result.details["risk_statistics"]["dec2"]["zero_count"] == 1


def test_numeric_surrounding_spaces_are_explicitly_accepted():
    frame = parser.parse_tabua_risco(
        zarc_csv([{"dec1": " 20 ", "Cod_Solo": " 1 ", "Cod_Ciclo": " 20 "}])
    )
    assert frame.loc[0, "dec1"] == 20
    assert frame.loc[0, "solo_codigo"] == 1
    assert frame.loc[0, "ciclo_codigo"] == 20


def test_original_text_and_leading_zeros_preserved():
    frame = parser.parse_tabua_risco(
        zarc_csv(
            [
                {
                    "Nome_cultura": " Soja ",
                    "municipio": "  Sorriso  ",
                    "Cod_Munic": "000123",
                    "Produtividade": "0,75",
                }
            ]
        )
    )
    assert frame.loc[0, "cultura"] == "soja"
    assert frame.loc[0, "cultura_original"] == " Soja "
    assert frame.loc[0, "municipio"] == "  Sorriso  "
    assert frame.loc[0, "municipio_sicor_codigo"] == "000123"
    assert frame.loc[0, "produtividade_texto"] == "0,75"


@pytest.mark.parametrize(
    "label,expected", [("PERENE", "perene"), ("OLERÍCOLA", "olericola"), ("SEM SAFRA", "sem_safra")]
)
def test_grouped_resource_preserves_three_modalities(label, expected):
    result = parser.parse_tabua_risco_bundle(
        zarc_csv([{"SafraIni": "", "SafraFin": label}]), expected_safra="perene"
    )
    assert result.frame.loc[0, "safra"] == expected
    assert result.frame.loc[0, "safra_inicio"] == ""
    assert result.frame.loc[0, "safra_fim"] == label


@pytest.mark.parametrize(
    "start,end",
    [
        ("", "2027"),
        ("2026", ""),
        ("2026", "2028"),
        ("2026", "PERENE"),
        ("", "unknown"),
        ("２０２６", "２０２７"),
    ],
)
def test_invalid_season_is_not_perennial(start, end):
    with pytest.raises(ParseError, match="SafraIni/Fin"):
        parser.parse_tabua_risco(zarc_csv([{"SafraIni": start, "SafraFin": end}]))


def test_mismatched_resource_is_rejected_before_filter():
    with pytest.raises(ParseError, match="difere do recurso"):
        parser.parse_tabua_risco_bundle(
            zarc_csv(), query=query.build_query(uf="SP"), expected_safra="2025/2026"
        )


def test_duplicate_rows_preserved_with_origin_positions():
    frame = parser.parse_tabua_risco(zarc_csv([{}, {}]))
    assert frame.registro_origem.tolist() == [1, 2]
    assert (
        frame.drop(columns="registro_origem")
        .iloc[0]
        .equals(frame.drop(columns="registro_origem").iloc[1])
    )


def test_origin_position_counts_blank_record_before_filter():
    content = zarc_csv([{"UF": "SP"}, {}]).splitlines(keepends=True)
    result = parser.parse_tabua_risco_bundle(
        content[0] + content[1] + b"\n" + content[2], query=query.build_query(uf="MT")
    )
    assert result.frame.registro_origem.tolist() == [3]
    assert result.details["source_rows"] == 3
    assert result.details["validated_rows"] == 2
    assert result.details["blank_physical_lines"] == 1


def test_multiline_field_preserves_record_position():
    frame = parser.parse_tabua_risco(zarc_csv([{"Portaria": "primeira\nsegunda"}, {}]))
    assert frame.portaria.tolist()[0] == "primeira\nsegunda"
    assert frame.registro_origem.tolist() == [1, 2]


@pytest.mark.parametrize("municipio", ["sorriso", "5107925", 5107925])
def test_municipality_selection_name_or_exact_code(municipio):
    result = parser.parse_tabua_risco_bundle(
        zarc_csv([{}, {"geocodigo": "5103403", "municipio": "Cuiabá"}]),
        query=query.build_query(municipio=municipio),
    )
    assert result.frame["geocodigo"].tolist() == ["5107925"]


def test_municipality_name_selects_by_geocode_not_by_label():
    result = parser.parse_tabua_risco_bundle(
        zarc_csv([{"municipio": "SORRISO - MT"}]), query=query.build_query(municipio="Sorriso")
    )
    assert len(result.frame) == 1


def test_cultura_catalogo_ausente_erro_apos_validar_populacao():
    with pytest.raises(InvalidParameterError, match="não encontrada"):
        parser.parse_tabua_risco_bundle(zarc_csv(), query=query.build_query(produto="sisal"))


def test_cultura_catalogo_ausente_nao_esconde_populacao_invalida():
    with pytest.raises(ParseError, match="dec36"):
        parser.parse_tabua_risco_bundle(
            zarc_csv([{"dec36": "bad"}]), query=query.build_query(produto="sisal")
        )


def test_fingerprint_ignores_values_and_detects_order():
    first = parser.parse_tabua_risco_bundle(zarc_csv()).details["layout_fingerprint"]["sha256"]
    other = parser.parse_tabua_risco_bundle(zarc_csv([{"dec1": "50"}])).details[
        "layout_fingerprint"
    ]["sha256"]
    reordered = parser.parse_tabua_risco_bundle(
        zarc_csv(headers=list(reversed(constants.ZARC_CSV_COLUMNS)))
    ).details["layout_fingerprint"]["sha256"]
    assert first == other
    assert first != reordered


def test_windows_1252_and_utf8_same_values():
    content = zarc_csv([{"Nome_cultura": "Feijão", "municipio": "Brasília"}])
    legacy = content.decode("utf-8-sig").encode("windows-1252")
    pd.testing.assert_frame_equal(
        parser.parse_tabua_risco(content), parser.parse_tabua_risco(legacy)
    )


def test_all_null_risk_polars_remains_nullable_int64():
    pl = pytest.importorskip("polars")
    frame = parser.parse_tabua_risco(zarc_csv([{"dec1": ""}]))
    converted = pl.from_pandas(frame)
    assert converted.schema["dec1"] == pl.Int64
    assert converted["dec1"].null_count() == 1


def test_tabua_real_cheia_vazia_e_contrato_com_os_mesmos_dtypes():
    content = (ROOT / "tests/golden_data/zarc/selecao_20260907/2026_2027.csv").read_bytes()
    cheio = parser.parse_tabua_risco_bundle(content).frame
    seletor = query.build_query(municipio=1600501)
    vazio = parser.parse_tabua_risco_bundle(content, query=seletor).frame
    contrato = contracts.get_contract("zoneamento_agricola").empty_frame()[list(cheio.columns)]
    assert len(cheio) and vazio.empty
    assert vazio.dtypes.to_dict() == cheio.dtypes.to_dict() == contrato.dtypes.to_dict()


GOLDEN = ROOT / "tests/golden_data/zarc/selecao_20260907/2026_2027.csv"
FRONTEIRA_UTF8 = b"a" * ((1 << 20) - 1) + "é".encode() + b"\n"


def _lotes(stream, **kwargs):
    batches = parser.iter_tabua_risco(stream, **kwargs)
    frames = []
    while True:
        try:
            frames.append(next(batches))
        except StopIteration as done:
            return frames, done.value


@pytest.mark.parametrize("batch_rows", [1, 4, 21, 100])
def test_lotes_nunca_passam_do_tamanho_e_somam_a_tabua(batch_rows):
    content = GOLDEN.read_bytes()
    bundle = parser.parse_tabua_risco_bundle(content)
    frames, details = _lotes(io.BytesIO(content), batch_rows=batch_rows)
    assert all(len(frame) == batch_rows for frame in frames[:-1])
    assert 1 <= len(frames[-1]) <= batch_rows
    pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), bundle.frame)
    assert details == bundle.details


def _colunas(frame):
    text = {name: frame[name].tolist() for name in constants.ZARC_STRING_COLUMNS}
    integers = {
        name: [None if pd.isna(value) else int(value) for value in frame[name]]
        for name in constants.ZARC_INTEGER_COLUMNS
    }
    return text, integers


def test_buffers_extend_igual_a_append():
    golden = parser.parse_tabua_risco(GOLDEN.read_bytes())
    nulo = parser.parse_tabua_risco(zarc_csv([{"dec1": "", "dec36": ""}]))
    buffers = _buffers.ZarcBuffers()
    buffers.extend(*_colunas(golden))
    buffers.extend(*_colunas(nulo))
    esperado = pd.concat([golden, nulo], ignore_index=True)
    assert esperado["dec1"].isna().any()
    pd.testing.assert_frame_equal(buffers.frame(), esperado, check_exact=True)


def test_dois_defeitos_vence_o_primeiro_do_arquivo():
    content = zarc_csv([{}, {"dec1": "NA"}]) + b'"unterminated'
    with pytest.raises(ParseError, match="Registro 2, linha física 3: dec1"):
        parser.parse_tabua_risco(content)


def test_arquivo_segue_aberto_e_varre_de_novo():
    stream = io.BytesIO(GOLDEN.read_bytes())
    first = parser.parse_tabua_risco_arquivo(stream)
    assert not stream.closed
    batches = parser.iter_tabua_risco(stream, batch_rows=4)
    next(batches)
    batches.close()
    assert not stream.closed
    again = parser.parse_tabua_risco_arquivo(stream)
    pd.testing.assert_frame_equal(again.frame, first.frame)
    assert again.details == first.details


@pytest.mark.parametrize(
    "content",
    [
        b"\xef\xbb\xbfNome;UF\n",
        "Feijão;Brasília\n".encode(),
        "Feijão;Brasília\n".encode("windows-1252"),
        b"a\x81b\n",
        FRONTEIRA_UTF8,
    ],
    ids=["bom", "utf8", "windows1252", "iso88591", "utf8_na_fronteira_do_bloco"],
)
def test_encoding_do_arquivo_igual_ao_dos_bytes(content):
    stream = io.BytesIO(content)
    stream.seek(5)
    assert encoding.detect_encoding_chain_stream(stream) == encoding.detect_encoding_chain(content)


def _varrer(content, chunk_rows, *, por_registro=False, **kwargs):
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(constants, "ZARC_PARSE_CHUNK_ROWS", chunk_rows)
        if por_registro:
            patch.setattr(parser, "_fatorar", lambda *_: None)
        try:
            frames, details = _lotes(io.BytesIO(content), **kwargs)
        except (ParseError, InvalidParameterError) as exc:
            return type(exc), str(exc)
    return frames, json.dumps(details, ensure_ascii=False)


def _mesmo_resultado(content, chunk_rows, **kwargs):
    rapido = _varrer(content, chunk_rows, **kwargs)
    oraculo = _varrer(content, chunk_rows, por_registro=True, **kwargs)
    if isinstance(oraculo[0], type) or isinstance(rapido[0], type):
        assert rapido == oraculo
        return oraculo
    assert rapido[1] == oraculo[1]
    assert len(rapido[0]) == len(oraculo[0])
    for obtido, esperado in zip(rapido[0], oraculo[0], strict=True):
        pd.testing.assert_frame_equal(obtido, esperado, check_exact=True)
    return oraculo


def _tabua_sintetica():
    riscos = ["0", "20", " 20 ", "", "50", "30", "40"]
    safras = [("2026", "2027")] * 4 + [("2025", "2026"), ("", "PERENE")]
    rows = [
        {
            "Nome_cultura": ["Soja", " Soja ", "Milho 2ª Safra"][i % 3],
            "UF": ["MT", "SP", "RS", "SP"][i % 4],
            "geocodigo": ["5107925", "3511409"][i % 2],
            "municipio": ["Sorriso", "Santa Rita D'Oeste", "Lençóis"][i % 3],
            "Cod_Solo": ["1", " 1 ", "12", "12", "3"][i % 5],
            "Cod_Ciclo": ["22", " 22 ", "21", "22", "20", "22", "13"][i % 7],
            "SafraIni": safras[i % 6][0],
            "SafraFin": safras[i % 6][1],
            **{name: riscos[(i + k) % 7] for k, name in enumerate(constants.ZARC_RISK_COLUMNS)},
        }
        for i in range(23)
    ]
    linhas = zarc_csv(rows).splitlines(keepends=True)
    return b"".join([*linhas[:14], b"\n", *linhas[14:]])


TABUAS = {"golden": GOLDEN.read_bytes, "sintetica": _tabua_sintetica}
CONSULTAS = {
    "nenhuma": None,
    "uf": {"uf": "SP"},
    "cultura_uf": {"produto": "soja", "uf": "RS"},
    "municipio": {"municipio": "3511409"},
    "solo_ciclo": {"solo": 12, "ciclo": 22},
}


LOTE_E_PEDACO = [
    (None, 1),
    (None, 5),
    (None, 10_000),
    (1, 5),
    (4, 5),
    (4, 10_000),
    (100, 1),
    (100, 5),
]
VARREDURAS = [
    (tabua, consulta, batch_rows, chunk_rows)
    for tabua in TABUAS
    for consulta in CONSULTAS
    for batch_rows, chunk_rows in (
        LOTE_E_PEDACO if consulta == "nenhuma" else [(None, 10_000), (2, 5), (100, 1)]
    )
]


@pytest.mark.parametrize("tabua,consulta,batch_rows,chunk_rows", VARREDURAS)
def test_vetorizado_igual_ao_por_registro(tabua, consulta, batch_rows, chunk_rows):
    filtro = CONSULTAS[consulta]
    seletor = None if filtro is None else query.build_query(**filtro)
    frames, _ = _mesmo_resultado(TABUAS[tabua](), chunk_rows, query=seletor, batch_rows=batch_rows)
    assert sum(map(len, frames))


DEFEITOS = {
    "branco": "branco",
    "largura": "largura",
    "decendio_faltando": "curta",
    "cultura_vazia": {"Nome_cultura": " "},
    "cod_cultura_vazio": {"Cod_Cultura": ""},
    "portaria_vazia": {"Portaria": ""},
    "codigo_textual": {"Cod_NM": "nan"},
    "geocodigo": {"geocodigo": "123"},
    "uf": {"UF": "ZZ"},
    "ciclo": {"Cod_Ciclo": "23"},
    "solo": {"Cod_Solo": "1.5"},
    "decendio_espaco": {"dec36": " "},
    "decendio_fora": {"dec1": "21"},
    "decendio_largo": {"dec2": "２０"},
    "safra_anual": {"SafraIni": "2026", "SafraFin": "2028"},
    "safra_sem_inicio": {"SafraIni": "", "SafraFin": "2027"},
    "safra_do_recurso": {"SafraIni": "2025", "SafraFin": "2026"},
    "dois_campos": {"UF": "ZZ", "dec36": "NA"},
}


def _com_defeito(defeito, posicao):
    rows = [{"dec1": "20" if i % 2 else "0", "UF": "SP" if i % 3 else "MT"} for i in range(15)]
    if isinstance(defeito, dict):
        rows[posicao - 1] = {**rows[posicao - 1], **defeito}
    linhas = zarc_csv(rows).splitlines(keepends=True)
    if defeito == "branco":
        linhas.insert(posicao, b"\n")
    elif defeito == "largura":
        linhas[posicao] = linhas[posicao].rstrip(b"\n") + b";x\n"
    elif defeito == "curta":
        linhas[posicao] = linhas[posicao].rsplit(b";", 1)[0] + b"\n"
    return b"".join(linhas)


@pytest.mark.parametrize("posicao", [1, 8, 15])
@pytest.mark.parametrize("defeito", list(DEFEITOS))
def test_defeito_por_regra_mesmo_erro(defeito, posicao):
    resultado = _mesmo_resultado(
        _com_defeito(DEFEITOS[defeito], posicao),
        5,
        query=query.build_query(uf="MT"),
        expected_safra="2026/2027",
    )
    if defeito == "branco":
        assert '"blank_physical_lines": 1' in resultado[1]
    else:
        assert resultado[0] is ParseError
        assert f"Registro {posicao}" in resultado[1]


def _estado(headers):
    return parser._Varredura(
        _buffers.ZarcBuffers(),
        [Counter() for _ in models.DEC_COLS],
        Counter(),
        Counter(),
        {},
        {name: {} for name in headers},
        {},
    )


SORTEIO = {
    "Cod_Ciclo": ["20", " 22 ", "21", "23", "x"],
    "Cod_Solo": ["1", "12", "4"],
    "UF": ["MT", "SP", "ZZ"],
    "geocodigo": ["5107925", "123"],
    "Nome_cultura": ["Soja", " "],
    "Cod_NM": ["", "12", "nan"],
    "dec1": ["0", "20", "", " 20 ", "21", "NA", " "],
    "dec36": ["0", "50", "", "21", "1.0"],
    "SafraIni/SafraFin": [("2026", "2027"), ("2025", "2026"), ("2026", "2028"), ("", "PERENE")],
}


def _valido_por_registro(rows, headers, expected_safra):
    lines = list(range(2, len(rows) + 2))
    try:
        list(
            parser._por_registro(_estado(headers), rows, lines, headers, None, expected_safra, None)
        )
    except ParseError:
        return False
    return True


def test_certificado_equivale_ao_modelo():
    sorteio = random.Random(0)
    headers = list(constants.ZARC_CSV_COLUMNS)
    base = dict(
        zip(headers, zarc_csv().decode("utf-8-sig").splitlines()[1].split(";"), strict=True)
    )
    estado = _estado(headers)
    certificados: Counter[bool] = Counter()
    for _ in range(300):
        rows = []
        for _ in range(sorteio.randint(1, 4)):
            row = dict(base)
            for name, pool in SORTEIO.items():
                value = sorteio.choice(pool) if sorteio.random() < 0.12 else pool[0]
                if name == "SafraIni/SafraFin":
                    row["SafraIni"], row["SafraFin"] = value
                else:
                    row[name] = value
            rows.append([row[name] for name in headers])
        fatores = parser._fatorar(rows, headers)
        assert fatores is not None
        certificado = parser._certificar(estado, fatores, "2026/2027")
        assert certificado == _valido_por_registro(rows, headers, "2026/2027"), rows
        certificados[certificado] += 1
    assert min(certificados[True], certificados[False]) >= 50


def _validadores_anotados(tipo):
    for parte in typing.get_args(tipo):
        if callable(getattr(parte, "func", None)):
            yield parte.func
        else:
            yield from _validadores_anotados(parte)


def test_modelo_so_tem_safra_como_regra_entre_campos():
    decorators = models.ZarcRecord.__pydantic_decorators__
    assert set(decorators.model_validators) == {"season"}
    assert not decorators.validators and not decorators.root_validators
    funcoes = [decorator.func for decorator in decorators.field_validators.values()]
    for field in models.ZarcRecord.model_fields.values():
        funcoes += [item.func for item in field.metadata if callable(getattr(item, "func", None))]
        funcoes += list(_validadores_anotados(field.annotation))
    assert {models._integer, models._risk} <= set(funcoes)
    assert len(funcoes) == len(decorators.field_validators) + 3
    assert all(len(inspect.signature(funcao).parameters) == 1 for funcao in funcoes)


def test_valor_ja_visto_invalido_em_outra_coluna():
    erro = _mesmo_resultado(zarc_csv([{}, {"Cod_Ciclo": "21"}, {"dec1": "21"}]), 1)
    assert erro[0] is ParseError
    assert "Registro 3, linha física 4: dec1" in erro[1]


def test_par_de_safra_valido_em_partes_e_invalido_junto():
    content = zarc_csv(
        [
            {"SafraIni": "2026", "SafraFin": "2027"},
            {"SafraIni": "2025", "SafraFin": "2026"},
            {"SafraIni": "2025", "SafraFin": "2027"},
        ]
    )
    erro = _mesmo_resultado(content, 1)
    assert erro[0] is ParseError
    assert "Registro 3, linha física 4: SafraIni/Fin" in erro[1]


@pytest.mark.parametrize(
    "coluna,limpo,filtro,erro",
    [
        ("dec1", "0", None, "dec1"),
        ("UF", "MT", None, "uf"),
        ("municipio", "Sorriso", None, None),
        ("Nome_cultura", "Soja", {"produto": "soja"}, None),
    ],
)
def test_nul_depois_do_valor_limpo_igual_ao_por_registro(coluna, limpo, filtro, erro):
    rows = [{coluna: limpo}, {coluna: limpo + "\0x"}, {coluna: limpo}]
    seletor = None if filtro is None else query.build_query(**filtro)
    resultado = _mesmo_resultado(zarc_csv(rows), 10_000, query=seletor)
    if erro is None:
        assert sum(map(len, resultado[0]))
    else:
        assert resultado[0] is ParseError
        assert f"Registro 2, linha física 3: {erro}" in resultado[1]


@pytest.mark.parametrize("batch_rows", [0, -1])
def test_lote_menor_que_um_recusado_antes_de_ler(batch_rows):
    with pytest.raises(InvalidParameterError, match="batch_rows"):
        next(parser.iter_tabua_risco(io.BytesIO(b""), batch_rows=batch_rows))


def test_lexemas_numericos_equivalentes_com_filtro_de_solo():
    rows = [
        {"Cod_Solo": solo, "dec1": risco, "Cod_Ciclo": ciclo}
        for solo, risco, ciclo in [
            (" 1 ", "040", "20"),
            ("01", " 20 ", "020"),
            ("1", "20", " 20 "),
            ("12", "050", "20"),
            ("001", "0", "20"),
        ]
    ]
    frames, _ = _mesmo_resultado(zarc_csv(rows), 10_000, query=query.build_query(solo=1))
    assert sum(map(len, frames)) == 4


def test_decendio_vazio_na_coluna_inteira_do_pedaco():
    rows = [{"dec5": "" if i < 3 else "20", "dec6": "" if i >= 3 else "0"} for i in range(6)]
    frames, details = _mesmo_resultado(zarc_csv(rows), 3, batch_rows=2)
    assert '"dec5": {"values": {"20": 3}, "empty_count": 3' in details


def test_textos_parecidos_com_nulo_preservados():
    marcas = ["NA", "nan", "None", "<NA>", "null"]
    rows = [{"municipio": marca, "Produtividade": marca} for marca in marcas]
    frames, _ = _mesmo_resultado(zarc_csv(rows), 10_000)
    assert frames[0]["municipio"].tolist() == marcas


@pytest.mark.parametrize("filtro", [None, {"uf": "SP"}])
def test_pedacos_rapidos_e_lentos_alternados_com_lote_atravessando(filtro):
    rows = [{"UF": "SP" if i % 2 else "MT"} for i in range(14)]
    linhas = zarc_csv(rows).splitlines(keepends=True)
    content = b"".join([*linhas[:5], b"\n", *linhas[5:11], b"\n", *linhas[11:]])
    seletor = None if filtro is None else query.build_query(**filtro)
    frames, details = _mesmo_resultado(content, 3, query=seletor, batch_rows=2)
    assert '"blank_physical_lines": 2' in details
    assert len(frames) > 1
