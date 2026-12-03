import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "autoscaler"))

from autoscaler import Politica, calcular_alvo, decidir, parse_demanda  # noqa: E402

P = Politica(minimo=1, maximo=5, concorrencia=2, cooldown_s=30, passo_descida=1)


def test_parse_demanda():
    assert parse_demanda("queued|9\nrunning|6\n") == {"queued": 9, "running": 6}
    assert parse_demanda("") == {"queued": 0, "running": 0}


def test_alvo_respeita_minimo_e_maximo():
    assert calcular_alvo(0, P) == 1       # sem demanda -> mínimo 1
    assert calcular_alvo(3, P) == 2       # ceil(3/2)
    assert calcular_alvo(15, P) == 5      # ceil(15/2)=8 -> limitado a 5
    assert calcular_alvo(500, P) == 5


def test_sobe_imediatamente():
    assert decidir(1, 5, None, 100.0, P) == (5, "ESCALAR_ACIMA", None)


def test_desce_so_depois_do_cooldown_e_de_um_em_um():
    novo, acao, desde = decidir(5, 1, None, 100.0, P)
    assert (novo, acao, desde) == (5, "AGUARDAR_COOLDOWN", 100.0)
    novo, acao, desde = decidir(5, 1, desde, 120.0, P)        # 20s < 30s
    assert (novo, acao) == (5, "AGUARDAR_COOLDOWN")
    novo, acao, desde = decidir(5, 1, desde, 131.0, P)        # 31s >= 30s
    assert (novo, acao, desde) == (4, "ESCALAR_ABAIXO", 131.0)


def test_demanda_volta_cancela_descida():
    _, _, desde = decidir(5, 1, None, 100.0, P)
    assert decidir(5, 5, desde, 110.0, P) == (5, "MANTER", None)


def test_garante_minimo():
    assert decidir(0, 1, None, 0.0, P) == (1, "GARANTIR_MINIMO", None)
