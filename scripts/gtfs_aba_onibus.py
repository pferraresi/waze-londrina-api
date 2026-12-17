"""
Gera data/onibus-rede.json, lido pela aba "Ônibus e chuva" do painel, a partir
do GTFS da CMTU e dos corredores da pesquisa (scripts/corredores_chuva.json).

Uso:
    python scripts/gtfs_aba_onibus.py gtfs.zip [AAAA-MM-DD]

A data (opcional) é o dia útil de referência; por padrão, a quarta-feira mais
próxima do meio do período de validade do arquivo, como em
scripts/gtfs_onibus_por_rua.py.

O arquivo de saída traz:
- totais do dia de referência (linhas, paradas atendidas, viagens);
- viagens por hora de partida (primeira parada de cada viagem);
- um trajeto simplificado por linha (o shape com mais viagens no dia);
- as paradas atendidas no dia;
- os corredores da pesquisa, com quantas linhas e viagens passam por eles.

Uma linha "passa pelo corredor" quando o seu trajeto acompanha o traçado do
corredor (a menos de DIST_M metros) por pelo menos COMPR_MIN metros, ou por
metade do corredor, se ele for mais curto. O traçado é amostrado a cada PASSO_M
metros. Assim a contagem vem da geometria, não do nome das paradas: evita, por
exemplo, confundir a Rodovia Celso Garcia Cid (PR-445) com a Avenida Celso
Garcia Cid, no centro.
"""
import csv
import io
import json
import math
import sys
import zipfile
from collections import Counter, defaultdict
from datetime import date, timedelta

DIST_M = 35        # distância máxima entre o traçado do corredor e o trajeto da linha
PASSO_M = 25       # amostragem do traçado do corredor
COMPR_MIN = 400    # metros do corredor que a linha precisa percorrer
SIMPLIFICA_M = 12  # tolerância da simplificação dos trajetos (Douglas-Peucker)


def ler(z, nome):
    return list(csv.DictReader(io.TextIOWrapper(z.open(nome), encoding="utf-8-sig")))


def servicos_do_dia(calendar, calendar_dates, dia):
    dias = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]
    d = dia.strftime("%Y%m%d")
    ativos = {c["service_id"] for c in calendar
              if c[dias[dia.weekday()]] == "1" and c["start_date"] <= d <= c["end_date"]}
    for e in calendar_dates:
        if e["date"] == d:
            (ativos.add if e["exception_type"] == "1" else ativos.discard)(e["service_id"])
    return ativos


# --- geometria em metros, projeção local (suficiente para uma cidade)
LAT0 = -23.31
KX = 111320 * math.cos(math.radians(LAT0))
KY = 110540


def xy(p):
    return (p[1] * KX, p[0] * KY)


def dist_seg(p, a, b):
    (px, py), (ax, ay), (bx, by) = p, a, b
    dx, dy = bx - ax, by - ay
    L = dx * dx + dy * dy
    t = 0 if L == 0 else max(0, min(1, ((px - ax) * dx + (py - ay) * dy) / L))
    return math.hypot(px - (ax + t * dx), py - (ay + t * dy))


def amostra(pts, passo):
    out = [xy(pts[0])]
    for a, b in zip(pts, pts[1:]):
        (ax, ay), (bx, by) = xy(a), xy(b)
        n = max(1, int(math.hypot(bx - ax, by - ay) // passo))
        out += [(ax + (bx - ax) * i / n, ay + (by - ay) * i / n) for i in range(1, n + 1)]
    return out


def simplifica(pts, tol):
    """Douglas-Peucker em metros; mantém a forma das curvas com poucos pontos."""
    if len(pts) < 3:
        return pts
    P = [xy(p) for p in pts]
    manter = [False] * len(pts)
    manter[0] = manter[-1] = True
    pilha = [(0, len(pts) - 1)]
    while pilha:
        i, j = pilha.pop()
        dmax, k = 0, None
        for m in range(i + 1, j):
            d = dist_seg(P[m], P[i], P[j])
            if d > dmax:
                dmax, k = d, m
        if k is not None and dmax > tol:
            manter[k] = True
            pilha += [(i, k), (k, j)]
    return [p for p, ok in zip(pts, manter) if ok]


def cobertura(corredor_xy, trajeto_xy):
    """Fração dos pontos do corredor a menos de DIST_M do trajeto."""
    xs = [p[0] for p in corredor_xy]
    ys = [p[1] for p in corredor_xy]
    x0, x1, y0, y1 = min(xs) - DIST_M, max(xs) + DIST_M, min(ys) - DIST_M, max(ys) + DIST_M
    segs = [(a, b) for a, b in zip(trajeto_xy, trajeto_xy[1:])
            if not (max(a[0], b[0]) < x0 or min(a[0], b[0]) > x1 or max(a[1], b[1]) < y0 or min(a[1], b[1]) > y1)]
    if not segs:
        return 0.0
    perto = sum(1 for p in corredor_xy if any(dist_seg(p, a, b) <= DIST_M for a, b in segs))
    return perto / len(corredor_xy)


def main(caminho, dia_ref=None):
    z = zipfile.ZipFile(caminho)
    calendar, cdates = ler(z, "calendar.txt"), ler(z, "calendar_dates.txt")
    ini = min(c["start_date"] for c in calendar)
    fim = max(c["end_date"] for c in calendar)
    if dia_ref:
        dia = date.fromisoformat(dia_ref)
    else:
        a = date(int(ini[:4]), int(ini[4:6]), int(ini[6:]))
        b = date(int(fim[:4]), int(fim[4:6]), int(fim[6:]))
        dia = a + (b - a) / 2
        while dia.weekday() != 2:                      # quarta-feira
            dia += timedelta(days=1)
    ativos = servicos_do_dia(calendar, cdates, dia)

    rotas = {r["route_id"]: r for r in ler(z, "routes.txt")}
    trips = {t["trip_id"]: t for t in ler(z, "trips.txt") if t["service_id"] in ativos}

    # primeira parada (hora de partida) e paradas atendidas
    partida, paradas_usadas = {}, set()
    with z.open("stop_times.txt") as f:
        for st in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            if st["trip_id"] not in trips:
                continue
            paradas_usadas.add(st["stop_id"])
            seq = int(st["stop_sequence"])
            if st["trip_id"] not in partida or seq < partida[st["trip_id"]][0]:
                partida[st["trip_id"]] = (seq, st["departure_time"] or st["arrival_time"])
    por_hora = [0] * 24
    for _, hora in partida.values():
        por_hora[int(hora.split(":")[0]) % 24] += 1

    # shapes
    shapes = defaultdict(list)
    with z.open("shapes.txt") as f:
        for s in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            shapes[s["shape_id"]].append((int(s["shape_pt_sequence"]), float(s["shape_pt_lat"]), float(s["shape_pt_lon"])))
    for k in shapes:
        shapes[k] = [(lat, lon) for _, lat, lon in sorted(shapes[k])]

    viagens_rota = Counter(t["route_id"] for t in trips.values())
    shapes_rota = defaultdict(Counter)
    for t in trips.values():
        if t.get("shape_id") in shapes:
            shapes_rota[t["route_id"]][t["shape_id"]] += 1

    trajetos = {}
    for rid, cont in shapes_rota.items():
        sid = cont.most_common(1)[0][0]
        pts = simplifica(shapes[sid], SIMPLIFICA_M)
        r = rotas.get(rid, {})
        trajetos[rid] = {
            "nome": r.get("route_long_name", ""),
            "numero": r.get("route_short_name", rid),
            "viagens": viagens_rota[rid],
            "pts": [[round(a, 5), round(b, 5)] for a, b in pts],
        }

    # corredores: linhas cujo trajeto (qualquer shape usado no dia) percorre o corredor
    base = json.load(open("scripts/corredores_chuva.json", encoding="utf-8"))
    shapes_xy = {sid: [xy(p) for p in shapes[sid]] for c in shapes_rota.values() for sid in c}
    corredores = []
    for c in base["corredores"]:
        cxy = amostra(c["tracado"], PASSO_M)
        minimo = min(COMPR_MIN / (len(cxy) * PASSO_M), 0.5)   # fração do corredor
        linhas = sorted(rid for rid, cont in shapes_rota.items()
                        if any(cobertura(cxy, shapes_xy[sid]) >= minimo for sid in cont))
        corredores.append({**c, "linhas": len(linhas), "linhas_ids": linhas,
                           "viagens": sum(viagens_rota[r] for r in linhas)})

    paradas = ler(z, "stops.txt")
    out = {
        "fonte": "CMTU Londrina, GTFS (programação do transporte coletivo)",
        "validade_arquivo": f"{ini[:4]}-{ini[4:6]}-{ini[6:]} a {fim[:4]}-{fim[4:6]}-{fim[6:]}",
        "dia_util_referencia": dia.isoformat(),
        "metodo_corredor": f"linha conta no corredor se o trajeto acompanha o traçado (até {DIST_M} m) por {COMPR_MIN} m ou por metade do corredor",
        "fonte_corredores": base["fonte"],
        "totais": {"linhas": len(viagens_rota), "paradas": len(paradas_usadas), "viagens": len(trips)},
        "viagens_por_hora": por_hora,
        "corredores": corredores,
        "trajetos": trajetos,
        "paradas": [[round(float(s["stop_lat"]), 5), round(float(s["stop_lon"]), 5)]
                    for s in paradas if s["stop_id"] in paradas_usadas],
    }
    with open("data/onibus-rede.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print(f"dia {dia}: {len(viagens_rota)} linhas, {len(paradas_usadas)} paradas, {len(trips)} viagens")
    for c in corredores:
        print(f"  {c['nome']}: {c['linhas']} linhas, {c['viagens']} viagens")


if __name__ == "__main__":
    main(*sys.argv[1:3])
