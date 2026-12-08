"""Calcula el rango de categorías de una tanda de Vidri para ejecutar_nube.py.

Uso: python tandas_vidri.py N   ->  imprime "INICIO FIN CANTIDAD" (rango 1-based, inclusivo)
     python tandas_vidri.py     ->  lista todas las tandas

Las tandas siguen el orden de prioridad de CATEGORY_URLS en scraper_vidri_2.py:
1 eléctrico y lámparas (20, 21); 2 herramientas y soldadura (46, 45);
3 fijaciones, protección, bombas, plomería y bronce (42, 43, 60, 25, 70);
4 pinturas, construcción y jardín (30, 41, 85, 86); 5 el resto.
"""
import ast
import re
import sys
from pathlib import Path

GRUPOS = [("20", "21"), ("46", "45"), ("42", "43", "60", "25", "70"), ("30", "41", "85", "86")]
NOMBRES = ["Eléctrico y lámparas", "Herramientas y soldadura",
           "Fijaciones, protección, bombas y plomería", "Pinturas, construcción y jardín", "Todo lo demás"]


def urls():
    arbol = ast.parse((Path(__file__).with_name("scraper_vidri_2.py")).read_text(encoding="utf-8-sig"))
    for nodo in arbol.body:
        if isinstance(nodo, ast.Assign) and any(getattr(t, "id", "") == "CATEGORY_URLS" for t in nodo.targets):
            return ast.literal_eval(nodo.value)
    raise SystemExit("No se encontró CATEGORY_URLS")


def tanda_de(url):
    codigo = re.search(r"/catalogo/(\d+)/", url).group(1)[:2]
    for i, grupo in enumerate(GRUPOS):
        if codigo in grupo:
            return i + 1
    return len(GRUPOS) + 1


def rangos():
    por_tanda = [tanda_de(u) for u in urls()]
    if por_tanda != sorted(por_tanda):
        raise SystemExit("CATEGORY_URLS no está ordenada por tandas; reordénela antes de usar tandas.")
    resultado = {}
    for posicion, t in enumerate(por_tanda, 1):
        inicio, fin = resultado.get(t, (posicion, posicion))
        resultado[t] = (inicio, posicion)
    return resultado


if __name__ == "__main__":
    r = rangos()
    if len(sys.argv) == 1:
        for t, (a, b) in r.items():
            print(f"Tanda {t}: {NOMBRES[t-1]} - categorías {a} a {b} ({b-a+1})")
    else:
        t = int(sys.argv[1]) if sys.argv[1].isdigit() else 0
        if t not in r:
            raise SystemExit(f"Tanda inválida; use un número entre 1 y {len(r)}")
        a, b = r[t]
        print(a, b, b - a + 1)
